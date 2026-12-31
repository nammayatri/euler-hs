module KV.TestSchema.Mesh where

import Data.Map.Strict (Map)
import qualified Data.Map.Strict as Map
import Data.Maybe (fromMaybe)
import qualified Data.Set as Set
import Data.Text (Text)
import EulerHS.KVConnector.Types (MeshConfig (..))
import System.Environment (getEnvironment)
import System.IO.Unsafe (unsafePerformIO)
import Text.Read (readMaybe)
import Prelude

meshConfig :: MeshConfig
meshConfig =
  MeshConfig
    { meshEnabled = dbMeshEnabledEnvVar,
      memcacheEnabled = memCacheEnabledEnvVar,
      cerealEnabled = cerealEnabledEnvVar,
      meshDBName = "ECRDB",
      ecRedisDBStream = "db-sync-stream",
      kvRedisClouds = [],
      kvRedisCloudFallback = False,
      multiCloudReadEnabled = False,
      kvCloudCodeRouting = True,
      kvCloudCodeWrite = True,
      kvTargetedListRead = False,
      kvRedisMigrationPeers = [],
      redisTtl = 43200,
      kvHardKilled = False,
      tableShardModRange = (0, 128),
      redisKeyPrefix = "",
      forceDrainToDB = False,
      recacheFindEnabled = False,
      exactPagingEnabled = False
    }

dbMeshTrackerTables :: Set.Set Text
dbMeshTrackerTables = Set.fromList []

dbMeshConfigTables :: Set.Set Text
dbMeshConfigTables = Set.fromList []

dbMeshEnabledEnvVar :: Bool
dbMeshEnabledEnvVar = fromMaybe True $ readMaybe =<< lookupEnv "DB_MESH_ENABLED"

memCacheEnabledEnvVar :: Bool
memCacheEnabledEnvVar = fromMaybe False $ readMaybe =<< lookupEnv "MEM_CACHE_ENABLED"

cerealEnabledEnvVar :: Bool
cerealEnabledEnvVar = fromMaybe False $ readMaybe =<< lookupEnv "CEREAL_ENABLED"

{-# NOINLINE environmentVars #-}
environmentVars :: Map String String
environmentVars = Map.fromList $ unsafePerformIO getEnvironment

lookupEnv :: String -> Maybe String
lookupEnv k = Map.lookup k environmentVars
