{-# LANGUAGE FlexibleContexts #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# LANGUAGE TypeApplications #-}
{-# OPTIONS_GHC -Wno-name-shadowing -Wno-type-defaults #-}

-- =============================================================================
-- kv-live-test — a full-surface, live, end-to-end test of the EulerHS KV
-- connector against a real Postgres + two Redis instances.
--
-- The table under test (Schema.KvLiveT) is defined the SAME way Namma Yatri
-- defines its KV tables: a Beam record + the `enableKVPGWithSortKey` splice
-- (see KvConnectorTH). Every public connector function in
-- EulerHS.KVConnector.Flow is exercised, asserting the RETURNED value, the
-- resulting Redis index state (SET membership / tombstones / index moves), the
-- DB-fallback path, multi-cloud union/dedup, and the error results.
--
-- Goal: if this is green for a table, that table's KV behaviour is proven —
-- no UAT round-trip needed.
--
-- Infra (same as sorted-set-live):
--   postgres on 5432, database euler_sorted_test  (table kv_live is auto-created)
--   redis-server --port 6379   (local cloud)
--   redis-server --port 6380   (peer cloud A)
--   cabal run euler-hs:exe:kv-live-test
-- =============================================================================
module KvLiveTests (runKvLiveTests, runRecacheTests) where

import Control.Concurrent.Async (mapConcurrently)
import qualified Data.Aeson as A
import Data.Aeson.Types (Parser, parseMaybe)
import qualified Data.ByteString as BS
import qualified Data.Text as T
import Data.Time (UTCTime (..), addUTCTime, fromGregorian, secondsToDiffTime)
import qualified Database.Beam.Postgres as BP
import qualified Database.PostgreSQL.Simple as PGS
import qualified EulerHS.Interpreters as I
import EulerHS.KVConnector.CloudTag (cloudCodeOfGuid, preferredConnForGuid, tagGuidWithCloud)
import EulerHS.KVConnector.Flow
  ( atLeastOneExistKVConnector,
    createWithKVConnector,
    createWoReturingKVConnector,
    deleteAllReturningWithKVConnector,
    deleteReturningWithKVConnector,
    deleteWithKVConnector,
    findAllFromKvRedis,
    findAllWithKVAndConditionalDBInternal,
    findAllWithKVConnector,
    findAllWithOptionsKVConnector,
    findAllWithOptionsKVConnector',
    findOneFromKvRedis,
    findWithKVConnector,
    updateAllReturningWithKVConnector,
    updateAllWithKVConnector,
    updateOneWithLockKVConnector,
    updateWithKVConnector,
    updateWoReturningWithKVConnector,
  )
import EulerHS.KVConnector.Types (KVLockConfig (..), MeshConfig (..), MeshMeta (..), MeshResult, TermWrap, defaultKVLockConfig)
import EulerHS.KVConnector.Utils (getPKeyWithShard)
import qualified EulerHS.Language as L
import EulerHS.Prelude hiding (id, note, putStrLn, show)
import qualified EulerHS.Runtime as R
import EulerHS.Types
  ( DBConfig,
    PoolConfig (..),
    PostgresConfig (..),
    mkPostgresPoolConfig,
  )
import qualified EulerHS.Types as T
import Schema
import Sequelize (Clause (..), OrderBy (..), Set (..), Term (..))
import System.Environment (setEnv)
import Prelude (Show (show), putStrLn)

-- =============================================================================
-- Config & infra
-- =============================================================================

dbConf :: DBConfig BP.Pg
dbConf =
  mkPostgresPoolConfig
    "kv-live"
    PostgresConfig
      { connectHost = "localhost",
        connectPort = 5432,
        connectUser = "postgres",
        connectPassword = "",
        connectDatabase = "euler_sorted_test"
      }
    PoolConfig {stripes = 1, keepAlive = 10, resourcesPerStripe = 4}

connName, connNamePeerA, connNamePeerB :: Text
connName = "KVRedis"
connNamePeerA = "KVRedisPeerA"
connNamePeerB = "KVRedisPeerB"

redisCfg :: T.KVDBConfig
redisCfg = T.mkKVDBConfig connName T.defaultKVDBConnConfig

redisCfgPeerA :: T.KVDBConfig
redisCfgPeerA = T.mkKVDBConfig connNamePeerA (T.defaultKVDBConnConfig {T.connectPort = 6380})

redisCfgPeerB :: T.KVDBConfig
redisCfgPeerB = T.mkKVDBConfig connNamePeerB (T.defaultKVDBConnConfig {T.connectPort = 6381})

-- Primary-only (single cloud) config — the common case.
meshCfg :: MeshConfig
meshCfg =
  MeshConfig
    { meshEnabled = True,
      cerealEnabled = False,
      memcacheEnabled = False,
      meshDBName = "ECRDB",
      ecRedisDBStream = "db-sync-stream",
      kvRedisClouds = [],
      kvRedisCloudFallback = False,
      multiCloudReadEnabled = False,
      kvCloudCodeRouting = True,
      kvCloudCodeWrite = True,
      kvTargetedListRead = False,
      kvRedisMigrationPeers = [],
      redisTtl = 3600,
      kvHardKilled = False,
      tableShardModRange = (0, 128),
      redisKeyPrefix = "",
      forceDrainToDB = False,
      recacheFindEnabled = False,
      exactPagingEnabled = False
    }

-- Treat peer A's Redis as this pod's local cloud (used to seed the "other cloud").
cfgPeerAAsLocal :: MeshConfig
cfgPeerAAsLocal = meshCfg {kvRedisClouds = [(1, connNamePeerA)]}

-- Real multi-cloud: local = 6379, peer A = 6380, cross-cloud reads on.
cfgMultiCloud :: MeshConfig
cfgMultiCloud = meshCfg {kvRedisClouds = [(0, connName), (1, connNamePeerA)], multiCloudReadEnabled = True, kvRedisCloudFallback = True}

cfgPeerBAsLocal :: MeshConfig
cfgPeerBAsLocal = meshCfg {kvRedisClouds = [(2, connNamePeerB)]}

cfgThreeCloud :: MeshConfig
cfgThreeCloud =
  meshCfg
    { kvRedisClouds = [(0, connName), (1, connNamePeerA), (2, connNamePeerB)],
      kvRedisCloudFallback = True,
      multiCloudReadEnabled = True
    }

cfgThreeCloudNoRouting :: MeshConfig
cfgThreeCloudNoRouting = cfgThreeCloud {kvCloudCodeWrite = False}

baseTime :: UTCTime
baseTime = UTCTime (fromGregorian 2026 1 1) (secondsToDiffTime 0)

-- id  group  status  cnt  note  secondsOffset
mkRow :: Text -> Text -> Text -> Int -> Maybe Text -> Integer -> KvLive
mkRow i g s c n secs =
  KvLiveT
    { id = i,
      groupId = g,
      status = s,
      cnt = c,
      note = n,
      updatedAt = addUTCTime (fromIntegral secs) baseTime,
      payload = "p-" <> i
    }

enc :: Text -> ByteString
enc = encodeUtf8

runFlow :: L.Flow a -> IO a
runFlow flow =
  R.withFlowRuntime Nothing $ \rt ->
    I.runFlow rt $ do
      _ <- L.initSqlDBConnection dbConf
      _ <- L.initKVDBConnection redisCfg
      _ <- L.initKVDBConnection redisCfgPeerA
      _ <- L.initKVDBConnection redisCfgPeerB
      flow

runRaw :: Text -> IO ()
runRaw sql = do
  c <- PGS.connectPostgreSQL "host=localhost port=5432 user=postgres dbname=euler_sorted_test"
  _ <- PGS.execute_ c (fromString (T.unpack sql))
  PGS.close c

ensureTable :: IO ()
ensureTable = do
  runRaw $
    "CREATE TABLE IF NOT EXISTS kv_live "
      <> "(id text PRIMARY KEY, group_id text NOT NULL, status text NOT NULL, "
      <> "cnt int NOT NULL, note text, updated_at timestamptz NOT NULL, payload text NOT NULL)"
  runRaw "CREATE TABLE IF NOT EXISTS kv_live_quoted (id text PRIMARY KEY, group_id text NOT NULL, updated_at timestamptz NOT NULL)"

cleanPg :: IO ()
cleanPg = runRaw "DELETE FROM kv_live" >> runRaw "DELETE FROM kv_live_quoted"

-- Insert a row directly into Postgres (NOT via KV) — to exercise the DB-fallback path.
insertDbRow :: KvLive -> IO ()
insertDbRow r = do
  c <- PGS.connectPostgreSQL "host=localhost port=5432 user=postgres dbname=euler_sorted_test"
  _ <-
    PGS.execute
      c
      "INSERT INTO kv_live (id,group_id,status,cnt,note,updated_at,payload) VALUES (?,?,?,?,?,?,?)"
      (id r, groupId r, status r, cnt r, note r, updatedAt r, payload r)
  PGS.close c

insertQuotedDbRow :: KvLiveQuoted -> IO ()
insertQuotedDbRow r = do
  c <- PGS.connectPostgreSQL "host=localhost port=5432 user=postgres dbname=euler_sorted_test"
  _ <- PGS.execute c "INSERT INTO kv_live_quoted (id,group_id,updated_at) VALUES (?,?,?)" (quotedId r, quotedGroupId r, quotedUpdatedAt r)
  PGS.close c

-- Hermetic: drop every key this test owns on BOTH clouds. Only the test's own
-- keyspace (kvLive_*, its Z:: sorted-index mirror) is touched — never a global FLUSH.
flushTestKeys :: L.Flow ()
flushTestKeys =
  forM_ [connName, connNamePeerA, connNamePeerB] $ \conn ->
    forM_ ["kvLive*", "Z::kvLive*", "kvlock_kvLive*"] $ \pat -> do
      eks <- L.runKVDB conn $ L.rawRequest ["KEYS", enc pat]
      case eks of
        Right (ks :: [ByteString]) -> unless (null ks) . void . L.runKVDB conn $ L.del ks
        Left _ -> pure ()

-- =============================================================================
-- Redis introspection helpers (raw, so assertions are about the ACTUAL stored state)
-- =============================================================================

-- The member stored in the secondary SET/ZSET (pkey incl. shard hash-tag).
pkOf :: KvLive -> ByteString
pkOf r = enc $ getPKeyWithShard r meshCfg.redisKeyPrefix meshCfg.tableShardModRange

-- Secondary SET keys, constructed exactly as the connector does: <table>_<field>_<value>.
groupSetKey :: Text -> Text
groupSetKey g = "kvLive_groupId_" <> g

sIsMember :: Text -> Text -> ByteString -> L.Flow Bool
sIsMember conn key member = do
  r <- L.runKVDB conn $ L.rawRequest ["SISMEMBER", enc key, member]
  pure $ case (r :: Either T.KVDBReply Integer) of
    Right 1 -> True
    _ -> False

-- Raw GET of a pkey's stored bytes (Nothing if the key is absent / hard-deleted).
redisGetRaw :: Text -> ByteString -> L.Flow (Maybe ByteString)
redisGetRaw conn key = do
  r <- L.runKVDB conn $ L.rawRequest ["GET", key]
  pure $ case (r :: Either T.KVDBReply (Maybe ByteString)) of
    Right mb -> mb
    Left _ -> Nothing

-- =============================================================================
-- Assertion helper
-- =============================================================================

check :: String -> Bool -> IO Bool
check label ok = do
  putStrLn $ "  " <> (if ok then "[PASS] " else "[FAIL] ") <> label
  pure ok

-- Compare only the Right side (MeshError has no Eq instance). Polymorphic in the
-- error type so it also works for the Either String produced by 'sortedIds'.
(=?=) :: Eq a => Either e a -> a -> Bool
Right y =?= x = y == x
Left _ =?= _ = False

infix 4 =?=

ids :: [KvLive] -> [Text]
ids = map id

-- pull the id list out of a MeshResult, sorted (order-insensitive comparisons)
sortedIds :: MeshResult [KvLive] -> Either String [Text]
sortedIds (Right rs) = Right (sort (ids rs))
sortedIds (Left e) = Left (show e)

-- =============================================================================
-- main
-- =============================================================================

-- | Run the full KV-connector surface against live PG + Redis. Returns True iff
--   every assertion passed. Sets up its own table and cleans its own PG rows +
--   Redis keys, so the caller need only ensure the servers are up.
runKvLiveTests :: IO Bool
runKvLiveTests = do
  setEnv "CLOUD_TYPE" "AWS"
  putStrLn "\n############################################################"
  putStrLn "#  kv-live — full KV connector surface (live PG + Redis)"
  putStrLn "############################################################"
  ensureTable
  cleanPg
  runFlow flushTestKeys

  results <-
    sequence
      [ tCreateReturning,
        tCreateWoReturning,
        tFindByPk,
        tFindBySecondary,
        tFindBySecondaryStatus,
        tFindMiss,
        tFindDbFallback,
        tFindOneFromKvRedis,
        tFindAll,
        tFindAllEmpty,
        tFindAllUnionDedup,
        tTargetedListRead,
        tFindAllFromKvRedis,
        tFindAllConditionalDb,
        tAtLeastOneExist,
        tAtLeastOneExistIgnoresStaleDbRows,
        tAtLeastOneExistPeerCloud,
        tFindAllWithOptions,
        tFindAllWithOptionsNoOrder,
        tResidualFilter,
        tUpdateReturning,
        tUpdateWoReturning,
        tUpdateMovesSecondaryIndex,
        tUpdateAdditiveMerge,
        tUpdateAllReturning,
        tUpdateAll,
        tDeleteTombstone,
        tDeleteReturning,
        tDeleteAllReturning,
        tMultiCloudFindPrimaryWins,
        tMultiCloudDedup,
        tFindOneOfMany,
        tMultiCloudPeerOnlyRead,
        tDeleteTombstoneMarker,
        tUpdateMaybeToNothing,
        tHardKilled,
        tParseClauses,
        tJsonbFallbackOnSchemaDrift,
        tLockAccumulates,
        tLockSerialisesConcurrentWriters,
        tLockUnlockedControl,
        tLockKVMiss,
        tLockTombstone,
        tLockContended,
        tLockHardKilled,
        tLockMovesSecondaryIndex,
        tLockEmptySetClause,
        tLockWritesDrainerStream,
        tLockPeerRedisWrite,
        tLockMultipleMatches,
        tFindAllWithOptionsPagingMixed,
        tFindAllWithOptionsQuotedPKey,
        tCloudTagRoundTrip,
        tThreeCloudTaggedRead,
        tThreeCloudUntaggedRead,
        tCloudFallbackFlag,
        tThreeCloudFindAllUnion,
        tThreeCloudUpdateRoutesToOwner,
        tThreeCloudDeleteRoutesToOwner,
        tRoutingOffWritesStayLocal,
        tMigrationPeer
      ]

  let passed = length (filter (== True) results)
      total = length results
  putStrLn $ "\n=== kv-live: " <> show passed <> "/" <> show total <> " passed ==="
  pure (passed == total)

-- =============================================================================
-- CREATE
-- =============================================================================

tCreateReturning :: IO Bool
tCreateReturning = do
  putStrLn "\n[1] createWithKVConnector — returns the created row, and it is findable + indexed"
  let row = mkRow "c1" "gC" "active" 1 (Just "n1") 100
  (res, found, inSet) <- runFlow $ do
    r <- createWithKVConnector dbConf meshCfg row
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("c1" :: Text))]
    m <- sIsMember connName (groupSetKey "gC") (pkOf row)
    pure (r, f, m)
  ok1 <- check "returns Right row == input" $ res =?= row
  ok2 <- check "findWithKVConnector finds it" $ found =?= (Just row)
  ok3 <- check "secondary SET has the pkey member" inSet
  pure (ok1 && ok2 && ok3)

tCreateWoReturning :: IO Bool
tCreateWoReturning = do
  putStrLn "\n[2] createWoReturingKVConnector — returns (), row is still written + findable"
  let row = mkRow "c2" "gC2" "active" 2 Nothing 100
  (res, found) <- runFlow $ do
    r <- createWoReturingKVConnector dbConf meshCfg row
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("c2" :: Text))]
    pure (r, f)
  ok1 <- check "returns Right ()" $ res =?= ()
  ok2 <- check "row is findable (note=Nothing round-trips)" $ found =?= (Just row)
  pure (ok1 && ok2)

-- =============================================================================
-- READ — find one
-- =============================================================================

tFindByPk :: IO Bool
tFindByPk = do
  putStrLn "\n[3] findWithKVConnector by primary key (Redis hit)"
  let row = mkRow "f3" "gF3" "active" 3 Nothing 100
  found <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    findWithKVConnector dbConf meshCfg [Is id (Eq ("f3" :: Text))]
  check "id=f3 ⇒ Just f3" $ found =?= (Just row)

tFindBySecondary :: IO Bool
tFindBySecondary = do
  putStrLn "\n[4] findWithKVConnector by secondary index (groupId)"
  let row = mkRow "f4" "gF4" "active" 4 Nothing 100
  found <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    findWithKVConnector dbConf meshCfg [Is groupId (Eq ("gF4" :: Text))]
  check "groupId=gF4 ⇒ Just f4" $ found =?= (Just row)

tFindBySecondaryStatus :: IO Bool
tFindBySecondaryStatus = do
  putStrLn "\n[5] findWithKVConnector by the SECOND secondary index (status)"
  let row = mkRow "f5" "gF5" "uniqstat5" 5 Nothing 100
  found <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    findWithKVConnector dbConf meshCfg [Is status (Eq ("uniqstat5" :: Text))]
  check "status=uniqstat5 ⇒ Just f5" $ found =?= (Just row)

tFindMiss :: IO Bool
tFindMiss = do
  putStrLn "\n[6] findWithKVConnector — no such row ⇒ Right Nothing"
  found <- runFlow $ findWithKVConnector dbConf meshCfg [Is id (Eq ("nope-6" :: Text))]
  check "absent id ⇒ Right Nothing" $ found =?= Nothing

tFindDbFallback :: IO Bool
tFindDbFallback = do
  putStrLn "\n[7] findWithKVConnector — row only in Postgres (not KV) ⇒ DB fallback returns it"
  let row = mkRow "f7" "gF7" "active" 7 (Just "dbonly") 100
  found <- runFlow $ do
    L.runIO $ insertDbRow row
    findWithKVConnector dbConf meshCfg [Is id (Eq ("f7" :: Text))]
  check "DB-only row returned via fallback" $ found =?= (Just row)

tFindOneFromKvRedis :: IO Bool
tFindOneFromKvRedis = do
  putStrLn "\n[8] findOneFromKvRedis — Redis-only (no DB fallback)"
  let kvRow = mkRow "f8a" "gF8" "active" 8 Nothing 100
      dbRow = mkRow "f8b" "gF8b" "active" 8 Nothing 100
  (inRedis, dbOnly) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg kvRow
    L.runIO $ insertDbRow dbRow
    a <- findOneFromKvRedis dbConf meshCfg [Is id (Eq ("f8a" :: Text))]
    b <- findOneFromKvRedis dbConf meshCfg [Is id (Eq ("f8b" :: Text))]
    pure (a, b)
  ok1 <- check "in-Redis row ⇒ Just" $ inRedis =?= (Just kvRow)
  ok2 <- check "DB-only row ⇒ Nothing (no fallback)" $ dbOnly =?= Nothing
  pure (ok1 && ok2)

-- =============================================================================
-- READ — find all
-- =============================================================================

tFindAll :: IO Bool
tFindAll = do
  putStrLn "\n[9] findAllWithKVConnector by secondary ⇒ all matching rows"
  let rows = [mkRow "a1" "gA9" "active" 1 Nothing 100, mkRow "a2" "gA9" "active" 2 Nothing 200, mkRow "a3" "gA9" "active" 3 Nothing 300]
  res <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gA9" :: Text))]
  check "groupId=gA9 ⇒ {a1,a2,a3}" $ sortedIds res =?= ["a1", "a2", "a3"]

tFindAllEmpty :: IO Bool
tFindAllEmpty = do
  putStrLn "\n[10] findAllWithKVConnector — no matches ⇒ Right []"
  res <- runFlow $ findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gEMPTY" :: Text))]
  check "no matches ⇒ []" $ sortedIds res =?= []

tFindAllUnionDedup :: IO Bool
tFindAllUnionDedup = do
  putStrLn "\n[11] findAllWithKVConnector — KV ∪ DB, deduped by primary key"
  let kvRow = mkRow "u1" "gU11" "active" 1 Nothing 100
      dbRow = mkRow "u2" "gU11" "active" 2 Nothing 200
  res <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg kvRow -- in KV (and would drain to DB)
    L.runIO $ insertDbRow dbRow -- only in DB
    L.runIO $ insertDbRow kvRow -- also in DB (simulate drained) → must dedup to one
    findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gU11" :: Text))]
  check "KV row + DB-only row, KV row not duplicated ⇒ {u1,u2}" $ sortedIds res =?= ["u1", "u2"]

tTargetedListRead :: IO Bool
tTargetedListRead = do
  putStrLn "\n[11b] findAllWithKVConnector — cloud-first list reads (kvTargetedListRead)"
  let cfgTargeted = cfgMultiCloud {kvTargetedListRead = True}
      cfgTargetedNoFallback = cfgTargeted {kvRedisCloudFallback = False}
      byGroup g = [Is groupId (Eq (g :: Text))]
      gLocal = guidFor 0 "a01"
      gPeer = guidFor 1 "c02"
      gFallback = guidFor 0 "d03"
  (off, onLocal, onPeer, onFallback, onNoFallback) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg (mkRow "tl1" gLocal "active" 1 Nothing 100)
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal (mkRow "tl2" gLocal "active" 2 Nothing 200)
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal (mkRow "tl3" gPeer "active" 3 Nothing 300)
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal (mkRow "tl4" gFallback "active" 4 Nothing 400)
    a <- findAllWithKVConnector dbConf cfgMultiCloud (byGroup gLocal)
    b <- findAllWithKVConnector dbConf cfgTargeted (byGroup gLocal)
    c <- findAllWithKVConnector dbConf cfgTargeted (byGroup gPeer)
    d <- findAllWithKVConnector dbConf cfgTargeted (byGroup gFallback)
    e <- findAllWithKVConnector dbConf cfgTargetedNoFallback (byGroup gFallback)
    pure (a, b, c, d, e)
  ok1 <- check "flag off, group tagged local: rows of both clouds ⇒ {tl1,tl2}" $ sortedIds off =?= ["tl1", "tl2"]
  ok2 <- check "flag on, group tagged local with a local hit: the peer is not asked ⇒ {tl1}" $ sortedIds onLocal =?= ["tl1"]
  ok3 <- check "flag on, group tagged for the peer cloud: found there ⇒ {tl3}" $ sortedIds onPeer =?= ["tl3"]
  ok4 <- check "flag on, tagged local but only in the peer, fallback on: found by the fallback ⇒ {tl4}" $ sortedIds onFallback =?= ["tl4"]
  ok5 <- check "flag on, tagged local but only in the peer, fallback off: not searched ⇒ []" $ sortedIds onNoFallback =?= []
  pure (ok1 && ok2 && ok3 && ok4 && ok5)

tFindAllFromKvRedis :: IO Bool
tFindAllFromKvRedis = do
  putStrLn "\n[12] findAllFromKvRedis — Redis only, no DB fallback"
  let kvRow = mkRow "k1" "gK12" "active" 1 Nothing 100
      dbRow = mkRow "k2" "gK12" "active" 2 Nothing 200
  res <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg kvRow
    L.runIO $ insertDbRow dbRow
    findAllFromKvRedis dbConf meshCfg [Is groupId (Eq ("gK12" :: Text))] Nothing
  check "only the KV row, DB row ignored ⇒ {k1}" $ sortedIds res =?= ["k1"]

tFindAllConditionalDb :: IO Bool
tFindAllConditionalDb = do
  putStrLn "\n[13] findAllWithKVAndConditionalDBInternal — KV hit serves KV; KV miss falls to DB"
  let kvRow = mkRow "cd1" "gCD13" "active" 1 Nothing 100
      dbRow = mkRow "cd2" "gCDDB" "active" 2 Nothing 200
  (kvHit, dbFall) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg kvRow
    L.runIO $ insertDbRow dbRow
    a <- findAllWithKVAndConditionalDBInternal dbConf meshCfg [Is groupId (Eq ("gCD13" :: Text))] Nothing
    b <- findAllWithKVAndConditionalDBInternal dbConf meshCfg [Is groupId (Eq ("gCDDB" :: Text))] Nothing
    pure (a, b)
  ok1 <- check "KV-present group ⇒ {cd1}" $ sortedIds kvHit =?= ["cd1"]
  ok2 <- check "KV-absent group ⇒ DB fallback {cd2}" $ sortedIds dbFall =?= ["cd2"]
  pure (ok1 && ok2)

tAtLeastOneExist :: IO Bool
tAtLeastOneExist = do
  putStrLn "\n[13a] atLeastOneExistKVConnector — several matches are True from Redis, from Postgres and with KV off; none is False"
  let existsIn cfg g = atLeastOneExistKVConnector dbConf cfg [Is groupId (Eq (g :: Text))]
  (kvHit, dbMany, none, kvOff, findOneMany) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg (mkRow "oe1" "gOEKV" "active" 1 Nothing 100)
    _ <- createWithKVConnector dbConf meshCfg (mkRow "oe2" "gOEKV" "active" 2 Nothing 200)
    L.runIO $ insertDbRow (mkRow "oe3" "gOEDB" "active" 1 Nothing 100)
    L.runIO $ insertDbRow (mkRow "oe4" "gOEDB" "active" 2 Nothing 200)
    (,,,,)
      <$> existsIn meshCfg "gOEKV"
      <*> existsIn meshCfg "gOEDB"
      <*> existsIn meshCfg "gOENone"
      <*> existsIn meshCfg {kvHardKilled = True} "gOEDB"
      <*> findWithKVConnector dbConf meshCfg [Is groupId (Eq ("gOEDB" :: Text))]
  ok1 <- check "two rows in Redis only ⇒ True" $ kvHit =?= True
  ok2 <- check "two rows in Postgres only ⇒ True" $ dbMany =?= True
  ok3 <- check "no rows ⇒ False" $ none =?= False
  ok4 <- check "KV off, two rows in Postgres ⇒ True" $ kvOff =?= True
  ok5 <- check "findOne on the same two Postgres rows ⇒ Nothing" $ findOneMany =?= Nothing
  pure (and [ok1, ok2, ok3, ok4, ok5])

tAtLeastOneExistIgnoresStaleDbRows :: IO Bool
tAtLeastOneExistIgnoresStaleDbRows = do
  putStrLn "\n[13b] atLeastOneExistKVConnector — undrained deletes and updates in Redis win over the stale Postgres rows"
  let deleted = mkRow "os1" "gOS" "active" 1 Nothing 100
      changed = mkRow "os2" "gOS" "active" 1 Nothing 200
      clause = [And [Is groupId (Eq ("gOS" :: Text)), Is cnt (Eq 1)]]
  (staleOnly, withFresh) <- runFlow $ do
    forM_ [deleted, changed] $ \row -> do
      _ <- createWithKVConnector dbConf meshCfg row
      L.runIO $ insertDbRow row
    _ <- deleteWithKVConnector dbConf meshCfg [Is id (Eq (id deleted))]
    _ <- updateWithKVConnector dbConf dbConf meshCfg [Set cnt 9] [Is id (Eq (id changed))]
    a <- atLeastOneExistKVConnector dbConf meshCfg clause
    L.runIO $ insertDbRow (mkRow "os3" "gOS" "active" 1 Nothing 300)
    b <- atLeastOneExistKVConnector dbConf meshCfg clause
    pure (a, b)
  ok1 <- check "only stale Postgres rows match ⇒ False" $ staleOnly =?= False
  ok2 <- check "a Postgres-only row behind the stale ones ⇒ True" $ withFresh =?= True
  pure (ok1 && ok2)

tAtLeastOneExistPeerCloud :: IO Bool
tAtLeastOneExistPeerCloud = do
  putStrLn "\n[13c] atLeastOneExistKVConnector — a row in another cloud's Redis counts when multi-cloud reads are on"
  (multi, localOnly) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal (mkRow "op1" "gOP" "active" 1 Nothing 100)
    a <- atLeastOneExistKVConnector dbConf cfgThreeCloud [Is groupId (Eq ("gOP" :: Text))]
    b <- atLeastOneExistKVConnector dbConf meshCfg [Is groupId (Eq ("gOP" :: Text))]
    pure (a, b)
  ok1 <- check "multi-cloud read ⇒ True" $ multi =?= True
  ok2 <- check "local-only read ⇒ False" $ localOnly =?= False
  pure (ok1 && ok2)

tFindAllWithOptions :: IO Bool
tFindAllWithOptions = do
  putStrLn "\n[14] findAllWithOptionsKVConnector — order by updatedAt desc, limit/offset"
  let rows = [mkRow "o1" "gO14" "active" 1 Nothing 100, mkRow "o2" "gO14" "active" 2 Nothing 200, mkRow "o3" "gO14" "active" 3 Nothing 300]
  (top2, off1) <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    a <- findAllWithOptionsKVConnector dbConf meshCfg [Is groupId (Eq ("gO14" :: Text))] (Desc updatedAt) (Just 2) Nothing
    b <- findAllWithOptionsKVConnector dbConf meshCfg [Is groupId (Eq ("gO14" :: Text))] (Desc updatedAt) (Just 1) (Just 1)
    pure (a, b)
  ok1 <- check "desc updatedAt limit 2 ⇒ [o3,o2]" $ (ids <$> top2) =?= ["o3", "o2"]
  ok2 <- check "desc updatedAt limit 1 offset 1 ⇒ [o2]" $ (ids <$> off1) =?= ["o2"]
  pure (ok1 && ok2)

-- Offset paging over a mix of Redis and Postgres rows, ordered by updatedAt desc:
--   pn1, pn2      Redis only (created, not drained)
--   pj4, pj5      in Postgres and updated in Redis
--   pj3           in Postgres, deleted through KV (tombstone)
--   pj1           in Postgres, updated in Redis so it no longer matches (cnt 0); found via the groupId index
--   the rest      Postgres only
-- Every (limit, offset) page must equal a slice of the merged order.
tFindAllWithOptionsPagingMixed :: IO Bool
tFindAllWithOptionsPagingMixed = do
  putStrLn "\n[47] findAllWithOptionsKVConnector (exactPagingEnabled) — offset paging over Redis + Postgres rows"
  let g = "gPG47" :: Text
      jRow n = mkRow ("pj" <> T.pack (show n)) g "active" n Nothing (fromIntegral n * 10)
      redisOnly = [mkRow "pn1" g "active" 11 Nothing 110, mkRow "pn2" g "active" 12 Nothing 120]
      updatedInRedis = map (\r -> r {note = Just "updated"}) [jRow 4, jRow 5]
      noLongerMatchingInRedis = (jRow 1) {cnt = 0}
      whereC = [Is groupId (Eq g), Is cnt (GreaterThan (0 :: Int))]
      expected = ["pn2", "pn1", "pj10", "pj9", "pj8", "pj7", "pj6", "pj5", "pj4", "pj2"]
      pageCases = [(l, o) | l <- [1 .. 4], o <- [0 .. 11]]
      want (l, o) = take l (drop o expected)
  mapM_ (insertDbRow . jRow) [1 .. 10]
  (single, multi) <- runFlow $ do
    forM_ (redisOnly ++ updatedInRedis ++ [noLongerMatchingInRedis, jRow 3]) (createWithKVConnector dbConf meshCfg)
    _ <- deleteWithKVConnector dbConf meshCfg [Is id (Eq ("pj3" :: Text))]
    let pagesWith cfg = forM pageCases $ \(l, o) -> do
          r <- findAllWithOptionsKVConnector dbConf cfg whereC (Desc updatedAt) (Just l) (Just o)
          pure ((l, o), ids <$> r)
    (,) <$> pagesWith meshCfg {exactPagingEnabled = True} <*> pagesWith cfgMultiCloud {exactPagingEnabled = True}
  let wrong pages = [(lo, either (const ["<error>"]) (\xs -> xs) r) | (lo, r) <- pages, either (const True) (/= want lo) r]
      report label pages = do
        forM_ (wrong pages) $ \(lo, got) -> putStrLn $ "    " <> label <> " page " <> show lo <> " expected " <> show (want lo) <> " got " <> show got
        check (label <> ": every (limit, offset) page is a slice of the merged order") (null (wrong pages))
  ok1 <- report "single Redis" single
  ok2 <- report "multi-cloud" multi
  pure (ok1 && ok2)

-- The table's mkSQLObject quotes Text values like mobility-core's. qb2 is in Redis and Postgres; the Postgres
-- leg must exclude it by its real id, so it comes back once.
tFindAllWithOptionsQuotedPKey :: IO Bool
tFindAllWithOptionsQuotedPKey = do
  putStrLn "\n[48] findAllWithOptionsKVConnector (exactPagingEnabled) — quoting mkSQLObject, a row in Redis and Postgres appears once"
  let qRow :: Text -> Text -> Integer -> KvLiveQuoted
      qRow i g secs = KvLiveQuotedT {quotedId = i, quotedGroupId = g, quotedUpdatedAt = addUTCTime (fromIntegral secs) baseTime}
      inBoth = qRow "qb2" "gQ48b" 20
      whereC = [Is quotedGroupId (In ["gQ48a", "gQ48b" :: Text])]
      expected = ["qa1", "qb2", "qa3", "qa4"]
  mapM_ insertQuotedDbRow [qRow "qa1" "gQ48a" 10, inBoth, qRow "qa3" "gQ48a" 30]
  (single, multi) <- runFlow $ do
    forM_ [inBoth, qRow "qa4" "gQ48a" 40] (createWithKVConnector dbConf meshCfg)
    let pageWith cfg = findAllWithOptionsKVConnector dbConf cfg whereC (Asc quotedUpdatedAt) (Just 10) (Just 0)
    (,) <$> pageWith meshCfg {exactPagingEnabled = True} <*> pageWith cfgMultiCloud {exactPagingEnabled = True}
  ok1 <- check "single Redis: [qa1, qb2, qa3, qa4], qb2 once" $ (map quotedId <$> single) =?= expected
  ok2 <- check "multi-cloud: [qa1, qb2, qa3, qa4], qb2 once" $ (map quotedId <$> multi) =?= expected
  pure (ok1 && ok2)

tFindAllWithOptionsNoOrder :: IO Bool
tFindAllWithOptionsNoOrder = do
  putStrLn "\n[15] findAllWithOptionsKVConnector' — limit/offset, no explicit order"
  let rows = [mkRow "n1" "gN15" "active" 1 Nothing 100, mkRow "n2" "gN15" "active" 2 Nothing 200, mkRow "n3" "gN15" "active" 3 Nothing 300]
  res <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    findAllWithOptionsKVConnector' dbConf meshCfg [Is groupId (Eq ("gN15" :: Text))] (Just 2) Nothing
  check "limit 2 ⇒ exactly 2 rows from the group" $ case res of
    Right rs -> length rs == 2 && all ((== "gN15") . groupId) rs
    Left _ -> False

tResidualFilter :: IO Bool
tResidualFilter = do
  putStrLn "\n[16] residual predicate on a non-indexed numeric column (cnt) filters in memory"
  let rows = [mkRow "r1" "gR16" "active" 7 Nothing 100, mkRow "r2" "gR16" "active" 9 Nothing 200]
  res <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gR16" :: Text)), Is cnt (Eq (7 :: Int))]
  check "groupId=gR16 AND cnt=7 ⇒ {r1}" $ sortedIds res =?= ["r1"]

-- =============================================================================
-- UPDATE
-- =============================================================================

tUpdateReturning :: IO Bool
tUpdateReturning = do
  putStrLn "\n[17] updateWithKVConnector — returns updated row; Redis value reflects it"
  let row = mkRow "up1" "gUP17" "active" 1 Nothing 100
  (res, reread) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    r <- updateWithKVConnector dbConf dbConf meshCfg [Set payload ("changed" :: Text)] [Is id (Eq ("up1" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("up1" :: Text))]
    pure (r, f)
  ok1 <- check "returns Just row with payload=changed" $ (fmap payload <$> res) =?= (Just "changed")
  ok2 <- check "subsequent read sees payload=changed" $ (fmap payload <$> reread) =?= (Just "changed")
  pure (ok1 && ok2)

tUpdateWoReturning :: IO Bool
tUpdateWoReturning = do
  putStrLn "\n[18] updateWoReturningWithKVConnector — returns (); change is persisted"
  let row = mkRow "up2" "gUP18" "active" 1 Nothing 100
  (res, reread) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    r <- updateWoReturningWithKVConnector dbConf dbConf meshCfg [Set cnt (42 :: Int)] [Is id (Eq ("up2" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("up2" :: Text))]
    pure (r, f)
  ok1 <- check "returns Right ()" $ res =?= ()
  ok2 <- check "cnt is now 42" $ (fmap cnt <$> reread) =?= (Just 42)
  pure (ok1 && ok2)

tUpdateMovesSecondaryIndex :: IO Bool
tUpdateMovesSecondaryIndex = do
  putStrLn "\n[19] updateWithKVConnector changing groupId moves the pkey between secondary SETs"
  let row = mkRow "mv1" "gOLD" "active" 1 Nothing 100
  (oldHas, newHas, foundNew) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    _ <- updateWithKVConnector dbConf dbConf meshCfg [Set groupId ("gNEW" :: Text)] [Is id (Eq ("mv1" :: Text))]
    a <- sIsMember connName (groupSetKey "gOLD") (pkOf row)
    b <- sIsMember connName (groupSetKey "gNEW") (pkOf row)
    f <- findWithKVConnector dbConf meshCfg [Is groupId (Eq ("gNEW" :: Text))]
    pure (a, b, f)
  ok1 <- check "old SET (gOLD) no longer has the pkey" (not oldHas)
  ok2 <- check "new SET (gNEW) has the pkey" newHas
  ok3 <- check "findable under new groupId" $ (fmap id <$> foundNew) =?= (Just "mv1")
  pure (ok1 && ok2 && ok3)

tUpdateAdditiveMerge :: IO Bool
tUpdateAdditiveMerge = do
  putStrLn "\n[20] additive merge — setting one column preserves the others (incl. a Just note)"
  let row = mkRow "am1" "gAM20" "active" 1 (Just "keepme") 100
  reread <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    _ <- updateWithKVConnector dbConf dbConf meshCfg [Set payload ("newpay" :: Text)] [Is id (Eq ("am1" :: Text))]
    findWithKVConnector dbConf meshCfg [Is id (Eq ("am1" :: Text))]
  ok1 <- check "payload updated" $ (fmap payload <$> reread) =?= (Just "newpay")
  ok2 <- check "note preserved (= Just keepme)" $ (fmap note <$> reread) =?= (Just (Just "keepme"))
  ok3 <- check "cnt preserved (= 1)" $ (fmap cnt <$> reread) =?= (Just 1)
  pure (ok1 && ok2 && ok3)

tUpdateAllReturning :: IO Bool
tUpdateAllReturning = do
  putStrLn "\n[21] updateAllReturningWithKVConnector — bulk update, returns all updated rows"
  let rows = [mkRow "ua1" "gUA21" "active" 1 Nothing 100, mkRow "ua2" "gUA21" "active" 2 Nothing 200]
  (res, rereads) <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    r <- updateAllReturningWithKVConnector dbConf dbConf meshCfg [Set status ("done" :: Text)] [Is groupId (Eq ("gUA21" :: Text))]
    f <- findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gUA21" :: Text))]
    pure (r, f)
  ok1 <- check "returns both updated rows {ua1,ua2}" $ sortedIds res =?= ["ua1", "ua2"]
  ok2 <- check "all rows now status=done" $ case rereads of
    Right rs -> not (null rs) && all ((== "done") . status) rs
    Left _ -> False
  pure (ok1 && ok2)

tUpdateAll :: IO Bool
tUpdateAll = do
  putStrLn "\n[22] updateAllWithKVConnector — bulk update without returning"
  let rows = [mkRow "al1" "gAL22" "active" 1 Nothing 100, mkRow "al2" "gAL22" "active" 2 Nothing 200]
  (res, rereads) <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    r <- updateAllWithKVConnector dbConf dbConf meshCfg [Set cnt (5 :: Int)] [Is groupId (Eq ("gAL22" :: Text))]
    f <- findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gAL22" :: Text))]
    pure (r, f)
  ok1 <- check "returns Right ()" $ res =?= ()
  ok2 <- check "all rows now cnt=5" $ case rereads of
    Right rs -> length rs == 2 && all ((== 5) . cnt) rs
    Left _ -> False
  pure (ok1 && ok2)

-- =============================================================================
-- DELETE
-- =============================================================================

tDeleteTombstone :: IO Bool
tDeleteTombstone = do
  putStrLn "\n[23] deleteWithKVConnector — writes a tombstone; row reads back as gone"
  let row = mkRow "del1" "gDEL23" "active" 1 Nothing 100
  (res, found, fromRedis) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    r <- deleteWithKVConnector dbConf meshCfg [Is id (Eq ("del1" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("del1" :: Text))]
    g <- findOneFromKvRedis dbConf meshCfg [Is id (Eq ("del1" :: Text))]
    pure (r, f, g)
  ok1 <- check "returns Right ()" $ res =?= ()
  ok2 <- check "findWithKVConnector ⇒ Nothing (dead)" $ found =?= Nothing
  ok3 <- check "findOneFromKvRedis ⇒ Nothing (tombstone)" $ fromRedis =?= Nothing
  pure (ok1 && ok2 && ok3)

tDeleteReturning :: IO Bool
tDeleteReturning = do
  putStrLn "\n[24] deleteReturningWithKVConnector — returns the deleted row"
  let row = mkRow "del2" "gDEL24" "active" 1 Nothing 100
  (res, found) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    r <- deleteReturningWithKVConnector dbConf meshCfg [Is id (Eq ("del2" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("del2" :: Text))]
    pure (r, f)
  ok1 <- check "returns Just (deleted row del2)" $ res =?= (Just row)
  ok2 <- check "subsequent find ⇒ Nothing" $ found =?= Nothing
  pure (ok1 && ok2)

tDeleteAllReturning :: IO Bool
tDeleteAllReturning = do
  putStrLn "\n[25] deleteAllReturningWithKVConnector — bulk delete, returns all deleted rows"
  let rows = [mkRow "da1" "gDA25" "active" 1 Nothing 100, mkRow "da2" "gDA25" "active" 2 Nothing 200]
  (res, remaining) <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    r <- deleteAllReturningWithKVConnector dbConf meshCfg [Is groupId (Eq ("gDA25" :: Text))]
    f <- findAllWithKVConnector dbConf meshCfg [Is groupId (Eq ("gDA25" :: Text))]
    pure (r, f)
  ok1 <- check "returns both deleted rows {da1,da2}" $ sortedIds res =?= ["da1", "da2"]
  ok2 <- check "group is now empty" $ sortedIds remaining =?= []
  pure (ok1 && ok2)

-- =============================================================================
-- MULTI-CLOUD
-- =============================================================================

tMultiCloudFindPrimaryWins :: IO Bool
tMultiCloudFindPrimaryWins = do
  putStrLn "\n[26] multi-cloud findWithKVConnector — a local HIT wins, peers not consulted"
  let localRow = mkRow "mc1" "gMC26" "active" 1 (Just "local") 100
      peerRow = mkRow "mc1" "gMC26" "active" 1 (Just "peer") 100
  found <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg localRow -- 6379
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal peerRow -- 6380
    findWithKVConnector dbConf cfgMultiCloud [Is id (Eq ("mc1" :: Text))]
  check "local copy (note=Just local) wins" $ (fmap note <$> found) =?= (Just (Just "local"))

tMultiCloudDedup :: IO Bool
tMultiCloudDedup = do
  putStrLn "\n[27] multi-cloud findAllWithOptions — a row in BOTH clouds appears once"
  let row = mkRow "mc2" "gMC27" "active" 1 Nothing 100
  res <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row -- 6379
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal row -- 6380
    findAllWithOptionsKVConnector dbConf cfgMultiCloud [Is groupId (Eq ("gMC27" :: Text))] (Desc updatedAt) (Just 10) Nothing
  check "row present in both clouds ⇒ returned once" $ (ids <$> res) =?= ["mc2"]

-- =============================================================================
-- ERROR / EDGE
-- =============================================================================

tFindOneOfMany :: IO Bool
tFindOneOfMany = do
  putStrLn "\n[28] findWithKVConnector where a secondary index matches >1 row ⇒ returns ONE (listToMaybe), no error"
  let rows = [mkRow "me1" "gME28" "active" 1 Nothing 100, mkRow "me2" "gME28" "active" 2 Nothing 200]
  res <- runFlow $ do
    forM_ rows (createWithKVConnector dbConf meshCfg)
    findWithKVConnector dbConf meshCfg [Is groupId (Eq ("gME28" :: Text))]
  check "two matches on a single-row find ⇒ Right (Just one-of-them), not an error" $ case res of
    Right (Just r) -> id r `elem` (["me1", "me2"] :: [Text])
    _ -> False

-- =============================================================================
-- ADDED STRICT TESTS — close the gaps a strictness audit found:
--   * the cross-cloud read path was never actually exercised (rows were always
--     in the local cloud too, so the local-hit short-circuit masked it);
--   * delete only checked find⇒Nothing, indistinguishable from a hard DEL;
--   * setting a Maybe column back to Nothing was untested.
-- =============================================================================

-- [29] The REAL multi-cloud invariant: a row that lives ONLY in a peer
-- cloud (6380) must be returned by a multi-cloud read (local MISS → peer).
-- A local-only read must NOT see it — proving it is genuinely peer-only,
-- so this would fail if the peer-read branch were broken.
tMultiCloudPeerOnlyRead :: IO Bool
tMultiCloudPeerOnlyRead = do
  putStrLn "\n[29] multi-cloud: a PEER-only row (6380) is read via local-miss→peer"
  let row = mkRow "scs1" "gSCS" "active" 1 (Just "only-on-peer") 100
  (viaMultiByPk, viaMultiBySecKey, localOnly, viaMultiAll) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal row -- write to 6380 ONLY
    a <- findWithKVConnector dbConf cfgMultiCloud [Is id (Eq ("scs1" :: Text))]
    b <- findWithKVConnector dbConf cfgMultiCloud [Is groupId (Eq ("gSCS" :: Text))]
    c <- findWithKVConnector dbConf meshCfg [Is id (Eq ("scs1" :: Text))] -- local-only cfg
    d <- findAllWithKVConnector dbConf cfgMultiCloud [Is groupId (Eq ("gSCS" :: Text))]
    pure (a, b, c, d)
  ok1 <- check "multi-cloud find by pk ⇒ Just (read from a peer)" $ viaMultiByPk =?= Just row
  ok2 <- check "multi-cloud find by secondary index ⇒ Just" $ viaMultiBySecKey =?= Just row
  ok3 <- check "local-only find ⇒ Nothing (row is genuinely NOT on the local cloud)" $ localOnly =?= Nothing
  ok4 <- check "multi-cloud findAll ⇒ {scs1}" $ sortedIds viaMultiAll =?= ["scs1"]
  pure (ok1 && ok2 && ok3 && ok4)

-- [30] delete writes a TOMBSTONE, not a hard DEL: the pkey value still exists in
-- Redis and decodes as dead ("DEAD" prefix), and the secondary SET still contains
-- the pkey. Distinguishes the real behaviour from a DEL (which would leave nil).
tDeleteTombstoneMarker :: IO Bool
tDeleteTombstoneMarker = do
  putStrLn "\n[30] deleteWithKVConnector writes a DEAD tombstone (not a hard DEL); SET membership kept"
  let row = mkRow "tomb1" "gTOMB" "active" 1 Nothing 100
  (rawAfter, setHasAfter) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    _ <- deleteWithKVConnector dbConf meshCfg [Is id (Eq ("tomb1" :: Text))]
    v <- redisGetRaw connName (pkOf row)
    m <- sIsMember connName (groupSetKey "gTOMB") (pkOf row)
    pure (v, m)
  ok1 <- check "pkey value still present after delete (tombstone, not nil)" $ isJust rawAfter
  ok2 <- check "stored value is DEAD-marked ('DEAD' prefix)" $ case rawAfter of
    Just bs -> "DEAD" `isPrefxOf` bs
    Nothing -> False
  ok3 <- check "secondary SET still contains the pkey (tombstone leaves index membership)" setHasAfter
  pure (ok1 && ok2 && ok3)

-- [31] Setting a Maybe column back to Nothing nulls it (the merge inserts
-- note:null). Covers the additive-merge Nothing path that was untested.
tUpdateMaybeToNothing :: IO Bool
tUpdateMaybeToNothing = do
  putStrLn "\n[31] update Set note Nothing ⇒ field becomes Nothing (other fields preserved)"
  let row = mkRow "mn1" "gMN" "active" 7 (Just "present") 100
  reread <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    _ <- updateWithKVConnector dbConf dbConf meshCfg [Set note (Nothing :: Maybe Text)] [Is id (Eq ("mn1" :: Text))]
    findWithKVConnector dbConf meshCfg [Is id (Eq ("mn1" :: Text))]
  ok1 <- check "note is now Nothing" $ (fmap note <$> reread) =?= Just Nothing
  ok2 <- check "cnt preserved (= 7)" $ (fmap cnt <$> reread) =?= Just 7
  ok3 <- check "status preserved (= active)" $ (fmap status <$> reread) =?= Just "active"
  pure (ok1 && ok2 && ok3)

-- bytes-prefix check without pulling in extra deps
isPrefxOf :: ByteString -> ByteString -> Bool
isPrefxOf p b = BS.take (BS.length p) b == p

-- [34] The JSONB fallback ("json fix"): when the Beam read hits Postgres error
-- 42703 (a column the record expects is missing from the table — schema drift),
-- the connector must recover by re-reading the row via a jsonb query instead of
-- erroring. We reproduce 42703 by dropping the nullable `note` column, then
-- restore it. Without the fallback, findAllWithKVConnector would return Left.
tJsonbFallbackOnSchemaDrift :: IO Bool
tJsonbFallbackOnSchemaDrift = do
  putStrLn "\n[34] JSONB fallback: a DB read against a drifted schema (missing column) recovers via jsonb"
  -- Postgres-only row, written before the column is dropped.
  runRaw "ALTER TABLE kv_live DROP COLUMN IF EXISTS note"
  runRaw "INSERT INTO kv_live (id,group_id,status,cnt,updated_at,payload) VALUES ('jb1','gJB','active',1,'2026-01-01T00:00:00Z','p-jb1')"
  res <- runFlow $ findAllWithKVConnector dbConf meshCfg [Is id (Eq ("jb1" :: Text))]
  runRaw "ALTER TABLE kv_live ADD COLUMN IF NOT EXISTS note text" -- restore for the other tests
  ok1 <- check "find recovers the row (jsonb fallback fired, not an error)" $ sortedIds res =?= ["jb1"]
  ok2 <- check "missing nullable column decodes to Nothing" $ case res of
    Right [r] -> note r == Nothing && payload r == "p-jb1"
    _ -> False
  pure (ok1 && ok2)

-- [32] kvHardKilled is the kill-switch: reads must bypass Redis and hit Postgres.
-- A Redis-only row becomes invisible; a Postgres-only row becomes visible.
tHardKilled :: IO Bool
tHardKilled = do
  putStrLn "\n[32] kvHardKilled ⇒ reads bypass Redis and hit Postgres directly"
  let cfgKill = meshCfg {kvHardKilled = True}
      kvRow = mkRow "hk1" "gHK" "active" 1 Nothing 100 -- Redis only
      dbRow = mkRow "hk2" "gHK" "active" 2 Nothing 200 -- Postgres only
  (kvOnly, dbOnly) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg kvRow
    L.runIO $ insertDbRow dbRow
    a <- findWithKVConnector dbConf cfgKill [Is id (Eq ("hk1" :: Text))]
    b <- findWithKVConnector dbConf cfgKill [Is id (Eq ("hk2" :: Text))]
    pure (a, b)
  ok1 <- check "Redis-only row is NOT found under kvHardKilled (Redis bypassed)" $ kvOnly =?= Nothing
  ok2 <- check "Postgres-only row IS found under kvHardKilled (served from DB)" $ dbOnly =?= Just dbRow
  pure (ok1 && ok2)

-- [33] Exercise the TH-generated MeshMeta clause decoders directly (the library's
-- read path resolves clauses via Beam descriptors, so these would otherwise be
-- untested). Valid columns decode; unknown columns fail.
tParseClauses :: IO Bool
tParseClauses = do
  putStrLn "\n[33] TH-generated parseFieldAndGetClause/parseSetClause: decode valid columns, reject unknown"
  let runP :: Parser a -> Maybe a
      runP p = parseMaybe (const p) ()
      validWhere = isJust (runP (parseFieldAndGetClause (A.String "g") "groupId" :: Parser (TermWrap BP.Postgres KvLiveT)))
      unknownWhere = isNothing (runP (parseFieldAndGetClause (A.String "g") "nosuchcol" :: Parser (TermWrap BP.Postgres KvLiveT)))
      validSet = isJust (runP (parseSetClause [("payload", A.String "x")] :: Parser [Set BP.Postgres KvLiveT]))
      unknownSet = isNothing (runP (parseSetClause [("nope", A.String "x")] :: Parser [Set BP.Postgres KvLiveT]))
  ok1 <- check "Where clause: valid column 'groupId' ⇒ parses" validWhere
  ok2 <- check "Where clause: unknown column ⇒ fails" unknownWhere
  ok3 <- check "Set clause: valid column 'payload' ⇒ parses" validSet
  ok4 <- check "Set clause: unknown column ⇒ fails" unknownSet
  pure (ok1 && ok2 && ok3 && ok4)

-- =============================================================================
-- Recache flags — run in a CHILD process that sets IS_CACHING_DB_FIND_ENABLED
-- and IS_RECACHING_ENABLED=True (these are read once per process as CAFs, so
-- they can't be toggled in the main run). See the orchestrator's --recache-phase.
-- =============================================================================
-- =============================================================================
-- updateOneWithLockKVConnector
-- =============================================================================

-- Retry budget generous enough that queued writers wait rather than fail.
lkCfg :: Text -> KVLockConfig
lkCfg k = (defaultKVLockConfig k) {lockMaxRetries = 200, lockRetryDelayMs = 5}

tLockAccumulates :: IO Bool
tLockAccumulates = do
  putStrLn "\n[35] updateOneWithLockKVConnector — set clause built from the row read inside the lock"
  let row = mkRow "lk1" "gLK35" "active" 5 Nothing 100
  (res, reread) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    r <-
      updateOneWithLockKVConnector
        dbConf
        dbConf
        meshCfg
        (lkCfg "lk1")
        (\cur -> [Set cnt (cnt cur + 10)])
        [Is id (Eq ("lk1" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("lk1" :: Text))]
    pure (r, f)
  ok1 <- check "returns row with cnt = 15 (5 + 10)" $ (fmap cnt <$> res) =?= Just 15
  ok2 <- check "reread sees cnt = 15" $ (fmap cnt <$> reread) =?= Just 15
  pure (ok1 && ok2)

-- The point of the whole function: N independent runtimes each doing cnt+1 on
-- the same row must all land. Each runFlow builds its own FlowRuntime and its
-- own connection pools, so this is genuinely N writers, not N threads sharing
-- one client.
tLockSerialisesConcurrentWriters :: IO Bool
tLockSerialisesConcurrentWriters = do
  putStrLn "\n[36] updateOneWithLockKVConnector — N concurrent +1 writers all land"
  let n = 10 :: Int
      row = mkRow "lk2" "gLK36" "active" 0 Nothing 100
  runFlow $ void $ createWithKVConnector dbConf meshCfg row
  _ <-
    mapConcurrently
      ( \_ ->
          runFlow $
            updateOneWithLockKVConnector
              dbConf
              dbConf
              meshCfg
              (lkCfg "lk2")
              (\cur -> [Set cnt (cnt cur + 1)])
              [Is id (Eq ("lk2" :: Text))]
      )
      [1 .. n]
  final <- runFlow $ findWithKVConnector dbConf meshCfg [Is id (Eq ("lk2" :: Text))]
  check ("all " <> show n <> " increments landed (cnt = " <> show n <> ")") $ (fmap cnt <$> final) =?= Just n

-- Control: the same workload through the ordinary read-then-update path, which
-- is what call sites do today. Reports how many increments were lost; passes as
-- long as it did not somehow exceed n.
tLockUnlockedControl :: IO Bool
tLockUnlockedControl = do
  putStrLn "\n[37] control — same workload without the lock (read outside, update after)"
  let n = 10 :: Int
      row = mkRow "lk7" "gLK37" "active" 0 Nothing 100
  runFlow $ void $ createWithKVConnector dbConf meshCfg row
  _ <-
    mapConcurrently
      ( \_ ->
          runFlow $ do
            cur <- findWithKVConnector dbConf meshCfg [Is id (Eq ("lk7" :: Text))]
            case cur of
              Right (Just c) ->
                void $
                  updateWithKVConnector
                    dbConf
                    dbConf
                    meshCfg
                    [Set cnt (cnt c + 1)]
                    [Is id (Eq ("lk7" :: Text))]
              _ -> pure ()
      )
      [1 .. n]
  final <- runFlow $ findWithKVConnector dbConf meshCfg [Is id (Eq ("lk7" :: Text))]
  let got = case final of
        Right (Just c) -> cnt c
        _ -> -1
  putStrLn $ "         (unlocked landed " <> show got <> "/" <> show n <> " — lost " <> show (n - got) <> ")"
  check "unlocked path never exceeds n" $ got <= n

tLockKVMiss :: IO Bool
tLockKVMiss = do
  putStrLn "\n[38] updateOneWithLockKVConnector — row present only in DB (KV miss)"
  let row = mkRow "lk3" "gLK38" "active" 7 Nothing 100
  insertDbRow row
  res <-
    runFlow $
      updateOneWithLockKVConnector
        dbConf
        dbConf
        meshCfg
        (lkCfg "lk3")
        (\cur -> [Set cnt (cnt cur + 3)])
        [Is id (Eq ("lk3" :: Text))]
  ok1 <- check "returns cnt = 10 (7 + 3), base taken from the DB row" $ (fmap cnt <$> res) =?= Just 10
  reread <- runFlow $ findWithKVConnector dbConf meshCfg [Is id (Eq ("lk3" :: Text))]
  ok2 <- check "reread sees cnt = 10" $ (fmap cnt <$> reread) =?= Just 10
  pure (ok1 && ok2)

tLockTombstone :: IO Bool
tLockTombstone = do
  putStrLn "\n[39] updateOneWithLockKVConnector — tombstoned row is a no-op"
  let row = mkRow "lk4" "gLK39" "active" 4 Nothing 100
  res <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    _ <- deleteWithKVConnector dbConf meshCfg [Is id (Eq ("lk4" :: Text))]
    updateOneWithLockKVConnector
      dbConf
      dbConf
      meshCfg
      (lkCfg "lk4")
      (\cur -> [Set cnt (cnt cur + 1)])
      [Is id (Eq ("lk4" :: Text))]
  check "returns Right Nothing (row already deleted)" $ (fmap cnt <$> res) =?= Nothing

tLockContended :: IO Bool
tLockContended = do
  putStrLn "\n[40] updateOneWithLockKVConnector — held lock ⇒ LockAcquisitionFailed"
  let row = mkRow "lk5" "gLK40" "active" 1 Nothing 100
      cfg = (defaultKVLockConfig "lk5") {lockMaxRetries = 3, lockRetryDelayMs = 5}
  (res, reread) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    -- Occupy the lock the way another writer would.
    _ <- L.runKVDB connName $ L.setOpts (enc "kvlock_kvLive_lk5") "1" (L.Seconds 30) L.SetAlways
    r <-
      updateOneWithLockKVConnector
        dbConf
        dbConf
        meshCfg
        cfg
        (\cur -> [Set cnt (cnt cur + 1)])
        [Is id (Eq ("lk5" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("lk5" :: Text))]
    pure (r, f)
  ok1 <- check "returns Left LockAcquisitionFailed" $ case res of
    Left e -> "LockAcquisitionFailed" `T.isInfixOf` T.pack (show e)
    Right _ -> False
  ok2 <- check "row is untouched (cnt still 1)" $ (fmap cnt <$> reread) =?= Just 1
  pure (ok1 && ok2)

tLockHardKilled :: IO Bool
tLockHardKilled = do
  putStrLn "\n[41] updateOneWithLockKVConnector — kvHardKilled ⇒ no lock, plain SQL update"
  let row = mkRow "lk6" "gLK41" "active" 2 Nothing 100
      killed = meshCfg {kvHardKilled = True}
  -- Seed straight into Postgres: with KV hard killed the base row is read from
  -- the DB, and createWithKVConnector writes only Redis + the drainer stream.
  insertDbRow row
  res <- runFlow $ do
    updateOneWithLockKVConnector
      dbConf
      dbConf
      killed
      (lkCfg "lk6")
      (\cur -> [Set cnt (cnt cur + 6)])
      [Is id (Eq ("lk6" :: Text))]
  ok1 <- check "returns cnt = 8 (2 + 6)" $ (fmap cnt <$> res) =?= Just 8
  held <- runFlow $ L.runKVDB connName $ L.get (enc "kvlock_kvLive_lk6")
  ok2 <- check "no lock key was created" $ case held of
    Right Nothing -> True
    _ -> False
  pure (ok1 && ok2)

-- Total drainer-stream entries across all shards. Every KV write must add
-- exactly one, or the DB will never converge on the new value.
streamLen :: L.Flow Integer
streamLen = do
  eks <- L.runKVDB connName $ L.rawRequest ["KEYS", enc "db-sync-stream*"]
  case (eks :: Either T.KVDBReply [ByteString]) of
    Left _ -> pure 0
    Right ks -> do
      lens <- forM ks $ \k -> do
        er <- L.runKVDB connName $ L.rawRequest ["XLEN", k]
        pure $ case (er :: Either T.KVDBReply Integer) of
          Right n -> n
          Left _ -> 0
      pure (sum lens)

tLockMovesSecondaryIndex :: IO Bool
tLockMovesSecondaryIndex = do
  putStrLn "\n[42] updateOneWithLockKVConnector — changing a secondary-key column moves the index"
  let row = mkRow "lk9" "gLKOLD" "active" 1 Nothing 100
  (oldHas, newHas, foundNew) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    _ <-
      updateOneWithLockKVConnector
        dbConf
        dbConf
        meshCfg
        (lkCfg "lk9")
        (\_ -> [Set groupId ("gLKNEW" :: Text)])
        [Is id (Eq ("lk9" :: Text))]
    a <- sIsMember connName (groupSetKey "gLKOLD") (pkOf row)
    b <- sIsMember connName (groupSetKey "gLKNEW") (pkOf row)
    f <- findWithKVConnector dbConf meshCfg [Is groupId (Eq ("gLKNEW" :: Text))]
    pure (a, b, f)
  ok1 <- check "old SET no longer holds the pkey" (not oldHas)
  ok2 <- check "new SET holds the pkey" newHas
  ok3 <- check "row is findable under the new secondary key" $ (fmap id <$> foundNew) =?= Just "lk9"
  pure (ok1 && ok2 && ok3)

-- A callback is far more likely than a literal list to yield no sets at all
-- (every branch of a conditional list comprehension false). An empty set clause
-- drains as "UPDATE t SET  WHERE ..." which is a syntax error, so it must never
-- reach the stream.
tLockEmptySetClause :: IO Bool
tLockEmptySetClause = do
  putStrLn "\n[43] updateOneWithLockKVConnector — callback yielding no sets must not poison the stream"
  let row = mkRow "lk10" "gLK43" "active" 3 Nothing 100
  (res, reread, before, after) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    b <- streamLen
    r <- updateOneWithLockKVConnector dbConf dbConf meshCfg (lkCfg "lk10") (const []) [Is id (Eq ("lk10" :: Text))]
    f <- findWithKVConnector dbConf meshCfg [Is id (Eq ("lk10" :: Text))]
    a <- streamLen
    pure (r, f, b, a)
  ok1 <- check "row is unchanged (cnt = 3)" $ (fmap cnt <$> reread) =?= Just 3
  ok2 <- check "returns without error" $ case res of
    Right _ -> True
    Left _ -> False
  ok3 <- check "no command pushed to the drainer stream" (after == before)
  pure (ok1 && ok2 && ok3)

tLockWritesDrainerStream :: IO Bool
tLockWritesDrainerStream = do
  putStrLn "\n[44] updateOneWithLockKVConnector — a real update reaches the drainer stream"
  let row = mkRow "lk11" "gLK44" "active" 1 Nothing 100
  (before, after) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg row
    b <- streamLen
    _ <-
      updateOneWithLockKVConnector
        dbConf
        dbConf
        meshCfg
        (lkCfg "lk11")
        (\cur -> [Set cnt (cnt cur + 4)])
        [Is id (Eq ("lk11" :: Text))]
    a <- streamLen
    pure (b, a)
  check "exactly one command pushed to the drainer stream" (after == before + 1)

tLockPeerRedisWrite :: IO Bool
tLockPeerRedisWrite = do
  putStrLn "\n[45] updateOneWithLockKVConnector — row only in a peer cloud: update lands there"
  let row = mkRow "lk12" "gLK45" "active" 2 Nothing 100
  (res, inSecondary, inLocal) <- runFlow $ do
    -- seed the other cloud only
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal row
    r <-
      updateOneWithLockKVConnector
        dbConf
        dbConf
        cfgMultiCloud
        (lkCfg "lk12")
        (\cur -> [Set cnt (cnt cur + 5)])
        [Is id (Eq ("lk12" :: Text))]
    a <- L.runKVDB connName $ L.rawRequest ["EXISTS", pkOf row]
    f <- findWithKVConnector dbConf cfgMultiCloud [Is id (Eq ("lk12" :: Text))]
    pure (r, f, a)
  ok1 <- check "returns cnt = 7 (2 + 5)" $ (fmap cnt <$> res) =?= Just 7
  ok2 <- check "reread across clouds sees cnt = 7" $ (fmap cnt <$> inSecondary) =?= Just 7
  ok3 <- check "local cloud did not gain a copy" $ case (inLocal :: Either T.KVDBReply Integer) of
    Right 0 -> True
    _ -> False
  pure (ok1 && ok2 && ok3)

tLockMultipleMatches :: IO Bool
tLockMultipleMatches = do
  putStrLn "\n[46] updateOneWithLockKVConnector — clause matching many rows is refused"
  let r1 = mkRow "lk13a" "gLK46" "active" 1 Nothing 100
      r2 = mkRow "lk13b" "gLK46" "active" 1 Nothing 100
  (res, c1, c2) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg r1
    _ <- createWithKVConnector dbConf meshCfg r2
    r <-
      updateOneWithLockKVConnector
        dbConf
        dbConf
        meshCfg
        (lkCfg "lk13")
        (\cur -> [Set cnt (cnt cur + 1)])
        [Is groupId (Eq ("gLK46" :: Text))]
    a <- findWithKVConnector dbConf meshCfg [Is id (Eq ("lk13a" :: Text))]
    b <- findWithKVConnector dbConf meshCfg [Is id (Eq ("lk13b" :: Text))]
    pure (r, a, b)
  ok1 <- check "returns Left rather than updating an arbitrary row" $ case res of
    Left _ -> True
    Right _ -> False
  ok2 <- check "neither row was modified" $ (fmap cnt <$> c1) =?= Just 1 && (fmap cnt <$> c2) =?= Just 1
  pure (ok1 && ok2)

runRecacheTests :: IO Bool
runRecacheTests = do
  putStrLn "\n############################################################"
  putStrLn "#  recache flags (IS_CACHING_DB_FIND_ENABLED / IS_RECACHING_ENABLED = True)"
  putStrLn "############################################################"
  ensureTable
  cleanPg
  runFlow flushTestKeys
  oks <- sequence [tCachingDbFindRecache, tUpdateRecache]
  let passed = length (filter (== True) oks)
  putStrLn $ "\n=== recache: " <> show passed <> "/" <> show (length oks) <> " passed ==="
  pure (and oks)

-- IS_CACHING_DB_FIND_ENABLED: a find that misses Redis and reads Postgres
-- recaches the row, so a follow-up Redis-only read now finds it.
tCachingDbFindRecache :: IO Bool
tCachingDbFindRecache = do
  putStrLn "\n[R1] IS_CACHING_DB_FIND_ENABLED: find miss→DB recaches the row into Redis"
  let row = mkRow "rc1" "gRC" "active" 1 Nothing 100
  (found, inRedisBefore, inRedisAfter) <- runFlow $ do
    L.runIO $ insertDbRow row -- Postgres only
    before <- findOneFromKvRedis dbConf meshCfg [Is id (Eq ("rc1" :: Text))]
    a <- findWithKVConnector dbConf meshCfg [Is id (Eq ("rc1" :: Text))] -- miss→DB→recache
    after <- findOneFromKvRedis dbConf meshCfg [Is id (Eq ("rc1" :: Text))]
    pure (a, before, after)
  ok0 <- check "precondition: row absent from Redis before the find" $ inRedisBefore =?= Nothing
  ok1 <- check "find returns the DB row" $ found =?= Just row
  ok2 <- check "row is NOW in Redis (recached by the find)" $ inRedisAfter =?= Just row
  pure (ok0 && ok1 && ok2)

-- IS_RECACHING_ENABLED: an update on a Redis-missing row pulls it from DB,
-- recaches it pod-local, and applies the update.
tUpdateRecache :: IO Bool
tUpdateRecache = do
  putStrLn "\n[R2] IS_RECACHING_ENABLED: update on a Redis-missing row recaches it + applies the change"
  let row = mkRow "rc2" "gRC2" "active" 5 Nothing 100
  (upd, inRedisAfter) <- runFlow $ do
    L.runIO $ insertDbRow row -- Postgres only
    a <- updateWithKVConnector dbConf dbConf meshCfg [Set cnt (99 :: Int)] [Is id (Eq ("rc2" :: Text))]
    b <- findOneFromKvRedis dbConf meshCfg [Is id (Eq ("rc2" :: Text))]
    pure (a, b)
  ok1 <- check "update returns the row with cnt=99" $ (fmap cnt <$> upd) =?= Just 99
  ok2 <- check "row is NOW in Redis with cnt=99 (recached pod-local)" $ (fmap cnt <$> inRedisAfter) =?= Just 99
  pure (ok1 && ok2)

-- =============================================================================
-- N-CLOUD (3 Redis: 6379 / 6380 / 6381) + cloud-tagged ids
-- =============================================================================

guidFor :: Int -> Text -> Text
guidFor code suffix = tagGuidWithCloud code ("123e4567-e89b-12d3-a456-426614174" <> suffix)

tCloudTagRoundTrip :: IO Bool
tCloudTagRoundTrip = do
  putStrLn "\n[N1] cloud tag — encode/decode round-trip, hint lookup, non-guid ids untouched"
  let base = "123e4567-e89b-12d3-a456-426614174abc"
      tagged = [tagGuidWithCloud c base | c <- [0 .. 9]]
  ok1 <- check "every code 0..9 decodes back to itself" $ map cloudCodeOfGuid tagged == map Just [0 .. 9]
  ok2 <- check "tagged id keeps UUID shape (36 chars, 4 dashes)" $ all (\t -> T.length t == 36 && T.count "-" t == 4) tagged
  ok3 <- check "only the last char changes" $ all (\t -> T.take 35 t == T.take 35 base) tagged
  ok4 <- check "non-guid id is not tagged" $ tagGuidWithCloud 1 "plain-id" == "plain-id" && cloudCodeOfGuid "plain-id12" == Nothing
  ok5 <-
    check "preferredConnForGuid maps code to connection" $
      preferredConnForGuid [(0, "a"), (1, "b")] (tagGuidWithCloud 1 base) == Just "b"
  ok6 <- check "unknown code gives no hint" $ preferredConnForGuid [(0, "a")] (tagGuidWithCloud 5 base) == Nothing
  pure (and [ok1, ok2, ok3, ok4, ok5, ok6])

tThreeCloudTaggedRead :: IO Bool
tThreeCloudTaggedRead = do
  putStrLn "\n[N2] 3 clouds: a row tagged for cloud 2 living only on 6381 is found by pk and by secondary key"
  let row = mkRow (guidFor 2 "001") "gN2" "active" 1 (Just "third") 100
  (byPk, bySec, localOnly, secondOnly) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal row
    a <- findWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id row))]
    b <- findWithKVConnector dbConf cfgThreeCloud [Is groupId (Eq ("gN2" :: Text))]
    c <- findWithKVConnector dbConf meshCfg [Is id (Eq (id row))]
    d <- findWithKVConnector dbConf cfgMultiCloud [Is id (Eq (id row))]
    pure (a, b, c, d)
  ok1 <- check "find by pk across 3 clouds" $ byPk =?= Just row
  ok2 <- check "find by secondary key across 3 clouds" $ bySec =?= Just row
  ok3 <- check "local-only read does not see it" $ localOnly =?= Nothing
  ok4 <- check "2-cloud (6379+6380) read does not see it" $ secondOnly =?= Nothing
  pure (and [ok1, ok2, ok3, ok4])

tThreeCloudUntaggedRead :: IO Bool
tThreeCloudUntaggedRead = do
  putStrLn "\n[N3] 3 clouds: untagged / mis-tagged ids are still found (parallel fallback)"
  let untagged = mkRow "n3-plain-id" "gN3" "active" 1 Nothing 100
      mistagged = mkRow (guidFor 0 "003") "gN3" "active" 2 Nothing 200
  (a, b) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal untagged
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal mistagged
    x <- findWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id untagged))]
    y <- findWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id mistagged))]
    pure (x, y)
  ok1 <- check "untagged id on 6381 found" $ a =?= Just untagged
  ok2 <- check "id tagged cloud 0 but stored on 6380 found" $ b =?= Just mistagged
  pure (ok1 && ok2)

tCloudFallbackFlag :: IO Bool
tCloudFallbackFlag = do
  putStrLn "\n[N5] findOne fallback to other clouds only when kvRedisCloudFallback is on"
  let cfgNoFallback = cfgThreeCloud {kvRedisCloudFallback = False}
      tagged = mkRow (guidFor 2 "020") "gN5" "active" 1 Nothing 100
      mistagged = mkRow (guidFor 0 "021") "gN5" "active" 2 Nothing 200
      untagged = mkRow "n5-plain-id" "gN5" "active" 3 Nothing 300
  (taggedOff, mistaggedOff, untaggedOff, mistaggedOn, untaggedOn) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal tagged
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal mistagged
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal untagged
    a <- findWithKVConnector dbConf cfgNoFallback [Is id (Eq (id tagged))]
    b <- findWithKVConnector dbConf cfgNoFallback [Is id (Eq (id mistagged))]
    c <- findWithKVConnector dbConf cfgNoFallback [Is id (Eq (id untagged))]
    d <- findWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id mistagged))]
    e <- findWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id untagged))]
    pure (a, b, c, d, e)
  ok1 <- check "flag off: id tagged for the owning cloud is found" $ taggedOff =?= Just tagged
  ok2 <- check "flag off: id tagged for another cloud is not searched elsewhere" $ mistaggedOff =?= Nothing
  ok3 <- check "flag off: untagged id only checks the local cloud" $ untaggedOff =?= Nothing
  ok4 <- check "flag on: mis-tagged id falls back and is found" $ mistaggedOn =?= Just mistagged
  ok5 <- check "flag on: untagged id falls back and is found" $ untaggedOn =?= Just untagged
  pure (and [ok1, ok2, ok3, ok4, ok5])

tThreeCloudFindAllUnion :: IO Bool
tThreeCloudFindAllUnion = do
  putStrLn "\n[N4] 3 clouds: findAll unions all clouds and dedups a row present in several"
  let r0 = mkRow (guidFor 0 "010") "gN4" "active" 1 Nothing 100
      r1 = mkRow (guidFor 1 "011") "gN4" "active" 2 Nothing 200
      r2 = mkRow (guidFor 2 "012") "gN4" "active" 3 Nothing 300
  (allRows, paged) <- runFlow $ do
    _ <- createWithKVConnector dbConf meshCfg r0
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal r1
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal r2
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal r1
    a <- findAllWithKVConnector dbConf cfgThreeCloud [Is groupId (Eq ("gN4" :: Text))]
    b <- findAllWithOptionsKVConnector dbConf cfgThreeCloud [Is groupId (Eq ("gN4" :: Text))] (Desc updatedAt) (Just 10) Nothing
    pure (a, b)
  ok1 <- check "findAll returns each id once" $ sortedIds allRows =?= sort (map id [r0, r1, r2])
  ok2 <- check "findAllWithOptions ordered, deduped" $ (ids <$> paged) =?= map id [r2, r1, r0]
  pure (ok1 && ok2)

tThreeCloudUpdateRoutesToOwner :: IO Bool
tThreeCloudUpdateRoutesToOwner = do
  putStrLn "\n[N5] 3 clouds: update of a row on 6381 is applied on 6381 only"
  let row = mkRow (guidFor 2 "020") "gN5" "active" 1 Nothing 100
  (res, onThird, onFirst, onSecond) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal row
    r <- updateWithKVConnector dbConf dbConf cfgThreeCloud [Set payload ("changed" :: Text)] [Is id (Eq (id row))]
    t <- findWithKVConnector dbConf cfgPeerBAsLocal [Is id (Eq (id row))]
    f <- redisGetRaw connName (pkOf row)
    s <- redisGetRaw connNamePeerA (pkOf row)
    pure (r, t, f, s)
  ok1 <- check "update returns the changed row" $ (fmap payload <$> res) =?= Just "changed"
  ok2 <- check "6381 copy reflects the change" $ (fmap payload <$> onThird) =?= Just "changed"
  ok3 <- check "nothing was written to 6379" $ isNothing onFirst
  ok4 <- check "nothing was written to 6380" $ isNothing onSecond
  pure (and [ok1, ok2, ok3, ok4])

tMigrationPeer :: IO Bool
tMigrationPeer = do
  putStrLn "\n[N7] migration peer (6381) is read whatever the cloud read flags say; other clouds keep their flags"
  let twoClouds = [(0, connName), (1, connNamePeerA)]
      cfgNoFallback = meshCfg {kvRedisClouds = twoClouds, multiCloudReadEnabled = True, kvRedisCloudFallback = False, kvRedisMigrationPeers = [connNamePeerB]}
      cfgFlagsOff = meshCfg {kvRedisClouds = twoClouds, kvRedisMigrationPeers = [connNamePeerB]}
      onPeer = mkRow (guidFor 0 "040") "gN7" "active" 1 Nothing 100
      onOtherCloud = mkRow "n7-plain-id" "gN7" "active" 2 Nothing 200
  (a, b, c, d, upd, onThird, onFirst, allRows) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal onPeer
    _ <- createWithKVConnector dbConf cfgPeerAAsLocal onOtherCloud
    a <- findWithKVConnector dbConf cfgNoFallback [Is id (Eq (id onPeer))]
    b <- findWithKVConnector dbConf cfgNoFallback [Is id (Eq (id onOtherCloud))]
    c <- findWithKVConnector dbConf cfgFlagsOff [Is id (Eq (id onPeer))]
    d <- findWithKVConnector dbConf cfgFlagsOff [Is id (Eq (id onOtherCloud))]
    u <- updateWithKVConnector dbConf dbConf cfgFlagsOff [Set payload ("changed" :: Text)] [Is id (Eq (id onPeer))]
    t <- findWithKVConnector dbConf cfgPeerBAsLocal [Is id (Eq (id onPeer))]
    f <- redisGetRaw connName (pkOf onPeer)
    rs <- findAllWithKVConnector dbConf cfgFlagsOff [Is groupId (Eq ("gN7" :: Text))]
    pure (a, b, c, d, u, t, f, rs)
  ok1 <- check "fallback off: row on the migration peer is found" $ a =?= Just onPeer
  ok2 <- check "fallback off: row on another cloud is still not searched" $ b =?= Nothing
  ok3 <- check "flags off: row on the migration peer is found" $ c =?= Just onPeer
  ok4 <- check "flags off: row on another cloud is not searched" $ d =?= Nothing
  ok5 <- check "flags off: update returns the changed row" $ (fmap payload <$> upd) =?= Just "changed"
  ok6 <- check "update lands on the migration peer copy" $ (fmap payload <$> onThird) =?= Just "changed"
  ok7 <- check "update wrote nothing to the local Redis" $ isNothing onFirst
  ok8 <- check "flags off: findAll includes the migration peer only" $ sortedIds allRows =?= [id onPeer]
  pure (and [ok1, ok2, ok3, ok4, ok5, ok6, ok7, ok8])

tThreeCloudDeleteRoutesToOwner :: IO Bool
tThreeCloudDeleteRoutesToOwner = do
  putStrLn "\n[N6] 3 clouds: delete of a row on 6381 tombstones it on 6381 only"
  let row = mkRow (guidFor 2 "030") "gN6" "active" 1 Nothing 100
  (afterDel, rawThird, rawFirst) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgPeerBAsLocal row
    _ <- deleteWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id row))]
    a <- findWithKVConnector dbConf cfgThreeCloud [Is id (Eq (id row))]
    t <- redisGetRaw connNamePeerB (pkOf row)
    f <- redisGetRaw connName (pkOf row)
    pure (a, t, f)
  ok1 <- check "row is gone for a 3-cloud read" $ afterDel =?= Nothing
  ok2 <- check "6381 holds a DEAD tombstone" $ maybe False ("DEAD" `isPrefxOf`) rawThird
  ok3 <- check "6379 untouched" $ isNothing rawFirst
  pure (and [ok1, ok2, ok3])

tRoutingOffWritesStayLocal :: IO Bool
tRoutingOffWritesStayLocal = do
  putStrLn "\n[N7] 3 clouds, cloud-digit routing off for the table: create and update of a row tagged for cloud 2 stay on 6379"
  let row = mkRow (guidFor 2 "040") "gN7" "active" 1 Nothing 100
  (res, onFirst, onThird) <- runFlow $ do
    _ <- createWithKVConnector dbConf cfgThreeCloudNoRouting row
    r <- updateWithKVConnector dbConf dbConf cfgThreeCloudNoRouting [Set payload ("changed" :: Text)] [Is id (Eq (id row))]
    f <- redisGetRaw connName (pkOf row)
    t <- redisGetRaw connNamePeerB (pkOf row)
    pure (r, f, t)
  ok1 <- check "update returns the changed row" $ (fmap payload <$> res) =?= Just "changed"
  ok2 <- check "6379 holds the row" $ not (isNothing onFirst)
  ok3 <- check "nothing was written to 6381" $ isNothing onThird
  pure (and [ok1, ok2, ok3])
