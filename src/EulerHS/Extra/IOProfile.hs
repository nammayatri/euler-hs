{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE MultiParamTypeClasses #-}

-- | Optional per-request IO profiling hook.
--
-- The embedding application puts an 'IOProfileSink' into the request's local
-- options under 'IOProfileSinkKey'. The interpreter then reports every
-- physical SQL / KV-Redis call to it. euler knows nothing about where the
-- events go; with no sink installed, nothing is reported.
module EulerHS.Extra.IOProfile
  ( IOEvent (..),
    IOKind (..),
    IOProfileSink (..),
    IOProfileSinkKey (..),
    ioProfileSinkOptionKey,
  )
where

import EulerHS.Options (mkOptionKey)
import EulerHS.Prelude
import EulerHS.Types (OptionEntity)

data IOKind = SqlCall | KvRedisCall
  deriving stock (Eq, Show)

-- | One finished physical call.
--
-- Every field is strict on purpose. The interpreter builds the event from the
-- call's result (rows, Redis reply); a lazy field such as @isRight res@ would
-- keep that whole result, and the 'ThreadId' behind 'ioThread', alive for as
-- long as the sink keeps the event (a profiler may keep events for the whole
-- request plus a wait for forked threads). With strict fields the event holds
-- only small, already evaluated values.
data IOEvent = IOEvent
  { ioKind :: !IOKind,
    -- | SQL statements for 'SqlCall' (joined by "; "); connection name for 'KvRedisCall'.
    --
    -- The SQL text is exactly what beam rendered and sent: parameter values
    -- are inlined (for example @WHERE token = 'abc'@). Treat it as personal data.
    ioTarget :: !Text,
    -- | Wall-clock start and end, in milliseconds.
    ioStartMs :: !Double,
    ioEndMs :: !Double,
    -- | Haskell thread that ran the call (shown form of ThreadId).
    ioThread :: !Text,
    ioOk :: !Bool,
    -- | "Module:line" in the application that made the call (the nearest call
    -- site outside euler-hs, e.g. where 'L.runDB' was called). Empty when unknown.
    ioCaller :: !Text
  }
  deriving stock (Show)

-- | What the application installs to receive 'IOEvent's.
--
-- Contract for the function inside:
--
--   * It runs synchronously, on the thread that made the SQL / Redis call,
--     right after the call finished and before the flow continues. Every
--     millisecond spent here is added to the request's latency.
--   * It must be fast and must not block: no disk or network IO, no waiting on
--     a full bounded queue or on a lock. Hand the event to something that
--     cannot block (an IORef, an unbounded or dropping queue) and return.
--   * Synchronous exceptions it throws are swallowed (the call is never
--     affected by them). Slowness is NOT contained: there is no timeout.
--   * It may be called from many threads at once (forked flows share the
--     request's options), so it must be thread safe.
--   * It must not keep the event longer than needed; the event is small, but
--     a request can produce thousands of them.
newtype IOProfileSink = IOProfileSink {reportIOEvent :: IOEvent -> IO ()}

data IOProfileSinkKey = IOProfileSinkKey
  deriving stock (Eq, Show, Generic, Ord)
  deriving anyclass (FromJSON, ToJSON)

instance OptionEntity IOProfileSinkKey IOProfileSink

-- | The key under which the sink lives in the local options map, built once.
--
-- 'mkOptionKey' renders the type name and JSON-encodes the key; doing that on
-- every SQL / Redis call is wasted work when profiling is off. A top-level
-- value is a CAF: evaluated at most once, shared by all callers.
ioProfileSinkOptionKey :: Text
ioProfileSinkOptionKey = mkOptionKey @IOProfileSinkKey @IOProfileSink IOProfileSinkKey
{-# NOINLINE ioProfileSinkOptionKey #-}
