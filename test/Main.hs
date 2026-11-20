-- | Every test runs with the default unlifting strategy of the caller,
-- 'SeqUnlift': the wrapped combinators must work without changing it.
module Main (main) where

import Control.Concurrent (threadDelay)
import Control.Concurrent.MVar (newEmptyMVar, putMVar, takeMVar)
import Control.Exception (ErrorCall (..), SomeException, throwIO, try)
import Data.IORef (atomicModifyIORef', newIORef, readIORef)
import Data.List (sort)
import Effectful
import Effectful.Error.Static (runErrorNoCallStack, throwError)
import Effectful.Reader.Static (ask, runReader)
import Effectful.State.Static.Local qualified as Local
import Effectful.State.Static.Shared qualified as Shared
import Effectful.Streamly.Stream qualified as Stream
import Streamly.Data.Fold qualified as Fold
import Streamly.Data.Stream.Prelude qualified as Streamly
import Test.Tasty (TestTree, defaultMain, localOption, mkTimeout, testGroup)
import Test.Tasty.HUnit (assertFailure, testCase, (@?=))

main :: IO ()
main = defaultMain tests

tests :: TestTree
tests =
  localOption (mkTimeout 10_000_000) $
    testGroup
      "effectful-streamly"
      [ testCase "streamly alone fails in Eff" $ do
          outcome <- try @SomeException . runEff $ Streamly.toList (Streamly.parList id [one 1, one 2])
          case outcome of
            Left _ -> pure ()
            Right values -> assertFailure ("expected a failure, got " <> show values)
      , testGroup
          "combinators"
          [ testCase "parList" $ do
              values <- runEff $ Stream.toList (Stream.parList id (map one [1 .. 50]))
              sort values @?= [1 .. 50]
          , testCase "parMapM" $ do
              values <- runEff $ Stream.toList (Stream.parMapM id (pure . (* 2)) (Stream.fromList [1 .. 20]))
              sort values @?= map (* 2) [1 .. 20 :: Int]
          , testCase "parMapM, ordered" $ do
              values <- runEff $ Stream.toList (Stream.parMapM (Stream.ordered True) (pure . (* 2)) (Stream.fromList [1 .. 20]))
              values @?= map (* 2) [1 .. 20 :: Int]
          , testCase "parConcatMap" $ do
              values <- runEff $ Stream.toList (Stream.parConcatMap id (\n -> Stream.fromList [n, n]) (Stream.fromList [1, 2, 3]))
              sort values @?= [1, 1, 2, 2, 3, 3 :: Int]
          , testCase "parZipWith" $ do
              values <- runEff $ Stream.toList (Stream.parZipWith id (+) (Stream.fromList [1, 2, 3]) (Stream.fromList [10, 20, 30]))
              values @?= [11, 22, 33 :: Int]
          , testCase "parReplicateM" $ do
              values <- runEff $ Stream.toList (Stream.parReplicateM id 5 (pure 'x'))
              values @?= "xxxxx"
          , testCase "fromCallback" $ do
              values <- runEff $ do
                let source = Stream.fromCallback (\push -> mapM_ push [1, 2, 3 :: Int])
                Stream.toList (Stream.take 3 source)
              values @?= [1, 2, 3]
          , testCase "interject" $ do
              values <- runEff . Stream.toList . Stream.take 3 $
                Stream.interject (pure 0) 0.01 (Stream.repeatM (liftIO (threadDelay 1_000_000) >> pure 1))
              values @?= [0, 0, 0 :: Int]
          , testCase "takeInterval yields nothing (streamly 0.11.1 defect)" $ do
              -- composewell/streamly#3271. When this fails, streamly has fixed
              -- takeInterval: update the documentation of the wrapper.
              values <- runEff $ Stream.toList (Stream.takeInterval 1 (Stream.fromList [1 .. 10 :: Int]))
              values @?= []
          , testCase "sampleIntervalEnd" $ do
              values <- runEff . Stream.toList . Stream.sampleIntervalEnd 0.05 $
                Stream.mapM (\n -> liftIO (threadDelay 5_000) >> pure n) (Stream.fromList [1 .. 40 :: Int])
              last values @?= 40
          , testCase "bracket releases when the stream stops" $ do
              released <- newIORef (0 :: Int)
              values <- runEff . Stream.toList $
                Stream.bracket (pure ()) (\() -> liftIO (atomicModifyIORef' released (\n -> (n + 1, ())))) (\() -> Stream.fromList "ab")
              values @?= "ab"
              readIORef released >>= (@?= 1)
          ]
      , testGroup
          "effects in workers"
          [ testCase "the streams really run at the same time" $ do
              (left, right) <- (,) <$> newEmptyMVar <*> newEmptyMVar
              let ping = Stream.fromEffect (liftIO (putMVar left () >> takeMVar right) >> pure "ping")
                  pong = Stream.fromEffect (liftIO (takeMVar left >> putMVar right ()) >> pure "pong")
              values <- runEff $ Stream.toList (Stream.parList id [ping, pong])
              sort values @?= ["ping", "pong" :: String]
          , testCase "a Reader is seen" $ do
              values <- runEff . runReader (10 :: Int) $
                Stream.toList (Stream.parMapM id (\n -> (+ n) <$> ask @Int) (Stream.fromList [1, 2, 3]))
              sort values @?= [11, 12, 13]
          , testCase "local state stays in the worker" $ do
              (_, final) <- runEff . Local.runState (0 :: Int) $
                Stream.toList (Stream.parList id (replicate 3 (Stream.fromEffect (Local.modify @Int (+ 1)))))
              final @?= 0
          , testCase "shared state reaches the consumer" $ do
              (_, final) <- runEff . Shared.runState (0 :: Int) $
                Stream.toList (Stream.parList id (replicate 3 (Stream.fromEffect (Shared.modify @Int (+ 1)))))
              final @?= 3
          , testCase "an Error reaches the handler of the consumer" $ do
              outcome <- runEff . runErrorNoCallStack @String $
                Stream.toList (Stream.parList id [one 1, Stream.fromEffect (throwError @String "boom"), one 3])
              outcome @?= Left "boom"
          , testCase "an exception reaches the consumer" $ do
              outcome <- try @ErrorCall . runEff $
                Stream.toList (Stream.parList id [one 1, Stream.fromEffect (liftIO (throwIO (ErrorCall "boom")))])
              outcome @?= Left (ErrorCall "boom")
          , testCase "a fold over a concurrent stream" $ do
              total <- runEff $ Stream.fold Fold.sum (Stream.parMapM id pure (Stream.fromList [1 .. 100 :: Int]))
              total @?= 5050
          ]
      ]
  where
    one :: Int -> Stream.Stream (Eff es) Int
    one = Stream.fromPure
