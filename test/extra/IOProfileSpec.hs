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

  it "the cached option key is the key setOptionLocal uses" $
    ioProfileSinkOptionKey `shouldBe` mkOptionKey @IOProfileSinkKey @IOProfileSink IOProfileSinkKey

-- | Stands in for the interpreter: a "query result" lives only in an unevaluated
-- @isRight res@. With strict 'IOEvent' fields 'evaluate' collapses that to a Bool;
-- with a lazy field the event would still point at the result.
eventFromResult :: IO (IOEvent, Weak (IORef String))
eventFromResult = do
  result <- newIORef (replicate 100000 'x')
  weakResult <- mkWeakIORef result (pure ())
  let res = Right result :: Either () (IORef String)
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
