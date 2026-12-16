module IOProfileSpec (spec) where

import qualified Control.Exception as Exception
import Data.IORef (mkWeakIORef)
import EulerHS.Extra.IOProfile
import EulerHS.Options (mkOptionKey)
import EulerHS.Prelude
import System.Mem (performGC)
import System.Mem.Weak (Weak, deRefWeak)
import Test.Hspec

spec :: Spec
spec = describe "EulerHS.Extra.IOProfile" $ do
  it "an event does not keep the call result alive" $ do
    (ev, weakResult) <- eventFromResult
    performGC
    stillAlive <- deRefWeak weakResult
    -- Reading 'ev' after the GC keeps the event itself alive during it.
    ioOk ev `shouldBe` True
    isJust stillAlive `shouldBe` False

  -- Control: the same setup with a lazy field must leak. If this fails, the
  -- test above cannot detect a lazy 'IOEvent' either (GHC folded the result away).
  it "a lazy event field does keep the call result alive (test harness check)" $ do
    (ev, weakResult) <- lazyEventFromResult
    performGC
    stillAlive <- deRefWeak weakResult
    lazyOk ev `shouldBe` True
    isJust stillAlive `shouldBe` True

  it "the cached option key is the key setOptionLocal uses" $
    ioProfileSinkOptionKey `shouldBe` mkOptionKey @IOProfileSinkKey @IOProfileSink IOProfileSinkKey

-- | Stands in for the SQL / Redis call: the outcome depends on a runtime read,
-- so GHC cannot decide @isRight@ at compile time and drop the result.
runCall :: IORef String -> IO (Either () (IORef String))
runCall ref = do
  s <- readIORef ref
  pure (if null s then Left () else Right ref)
{-# NOINLINE runCall #-}

newCallResult :: IO (IORef String, Weak (IORef String), Either () (IORef String))
newCallResult = do
  result <- newIORef (replicate 100000 'x')
  weakResult <- mkWeakIORef result (pure ())
  res <- runCall result
  pure (result, weakResult, res)
{-# NOINLINE newCallResult #-}

-- | The call result lives only in an unevaluated @isRight res@. With strict
-- 'IOEvent' fields 'evaluate' collapses that to a Bool; with a lazy field the
-- event would still point at the result.
eventFromResult :: IO (IOEvent, Weak (IORef String))
eventFromResult = do
  (_, weakResult, res) <- newCallResult
  ev <-
    Exception.evaluate
      IOEvent
        { ioKind = SqlCall,
          ioTarget = "select 1",
          ioStartMs = 0,
          ioEndMs = 1,
          ioThread = "ThreadId 1",
          ioOk = isRight res,
          ioCaller = ""
        }
  pure (ev, weakResult)
{-# NOINLINE eventFromResult #-}

-- | What 'IOEvent' would look like with a lazy field.
newtype LazyEvent = LazyEvent {lazyOk :: Bool}

lazyEventFromResult :: IO (LazyEvent, Weak (IORef String))
lazyEventFromResult = do
  (_, weakResult, res) <- newCallResult
  ev <- Exception.evaluate (LazyEvent (isRight res))
  pure (ev, weakResult)
{-# NOINLINE lazyEventFromResult #-}
