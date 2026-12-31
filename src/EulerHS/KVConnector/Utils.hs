{-# LANGUAGE AllowAmbiguousTypes #-}
{-# LANGUAGE NamedFieldPuns #-}
{-# LANGUAGE RankNTypes #-}
{-# LANGUAGE ScopedTypeVariables #-}
{-# OPTIONS_GHC -Wno-redundant-constraints #-}

module EulerHS.KVConnector.Utils where

import qualified Data.Aeson as A
import Data.Aeson.Encode.Pretty (encodePretty)
import qualified Data.Aeson.Key as AKey
import qualified Data.Aeson.KeyMap as AKM
import qualified Data.Aeson.Types as AT
import qualified Data.ByteString.Lazy as BSL
-- import           Servant (err500)

import Data.Either.Extra (mapLeft, mapRight)
import qualified Data.Fixed as Fixed
import qualified Data.HashMap.Strict as HM
import qualified Data.HashSet as HS
import Data.List (findIndices, intersect)
import qualified Data.List as DL
import qualified Data.Map.Strict as SMap
import qualified Data.Maybe as DM
import qualified Data.Serialize as Cereal
import qualified Data.Serialize as Serialize
import qualified Data.Set as Set
import qualified Data.Text as T
import Data.Time.Clock (UTCTime, secondsToNominalDiffTime)
import Data.Time.LocalTime (LocalTime, addLocalTime)
import qualified Database.Beam as B
import qualified Database.Beam.Schema.Tables as B
import qualified Database.Redis as DR
import EulerHS.KVConnector.CloudTag (preferredConnForGuid)
import EulerHS.KVConnector.Encoding ()
import qualified EulerHS.KVConnector.Encoding as Encoding
import EulerHS.KVConnector.Metrics (KVMetric (..), incrementMetric, observeSecondaryKeyElements)
import EulerHS.KVConnector.Types
  ( DBCommandVersion (..),
    DBLogEntry (..),
    KVConnector (..),
    MerchantID (..),
    MeshConfig (..),
    MeshError (..),
    MeshMeta (..),
    MeshResult,
    Operation (..),
    PrimaryKey (..),
    SKeyFilter (..),
    SecondaryKey (..),
    Source (..),
    TermWrap (..),
    localKvRedis,
    skeyValueCovered,
  )
import EulerHS.KVDB.Types (KVDBReply)
import qualified EulerHS.Language as L
import qualified EulerHS.Logger.Types as Log
import EulerHS.Prelude
import EulerHS.SqlDB.Types (DBError (..), DBErrorType (..))
import EulerHS.Types (ApiTag (..))
import Juspay.Extra.Config (lookupEnvT)
import Safe (atMay)
import Sequelize (Clause (..), Model, Set (..), Term (..), Where, columnize, fromColumnar', modelTableName)
import Sequelize.SQLObject (ToSQLObject (..))
import System.Random (randomRIO)
import Text.Casing (quietSnake)
import Unsafe.Coerce (unsafeCoerce)

jsonKeyValueUpdates ::
  forall be table.
  (HasCallStack, Model be table, MeshMeta be table) =>
  DBCommandVersion ->
  [Set be table] ->
  [(Text, A.Value)]
jsonKeyValueUpdates version = fmap (jsonSet version)

jsonSet ::
  forall be table.
  (HasCallStack, Model be table, MeshMeta be table) =>
  DBCommandVersion ->
  Set be table ->
  (Text, A.Value)
jsonSet V1 (Set column value) = (key, modifiedValue)
  where
    key =
      B._fieldName . fromColumnar' . column . columnize $
        B.dbTableSettings (meshModelTableEntityDescriptor @table @be)
    modifiedValue = A.toJSON value
jsonSet V2 (Set column value) = (key, modifiedValue)
  where
    key =
      B._fieldName . fromColumnar' . column . columnize $
        B.dbTableSettings (meshModelTableEntityDescriptor @table @be)
    modifiedValue = A.toJSON . convertToSQLObject $ value
jsonSet _ (SetDefault _) = error "Default values are not supported"

-- | Update the model by setting it's fields according the given
--   key value mapping.
updateModel ::
  forall be table.
  ( MeshMeta be table,
    ToJSON (table Identity)
  ) =>
  table Identity ->
  [(Text, A.Value)] ->
  MeshResult A.Value
updateModel model updVals = do
  let updVals' = map (\(key, v) -> (AKey.fromText key, SMap.findWithDefault id key (valueMapper @be @table) v)) updVals
  case A.toJSON model of
    A.Object o -> Right (A.Object $ foldr (uncurry AKM.insert) o updVals')
    o ->
      Left $
        MUpdateFailed
          ( "Failed to update a model. Expected a JSON object but got '"
              <> (decodeUtf8 . BSL.toStrict . encodePretty $ o)
              <> "'."
          )

getDataFromRedisForPKey ::
  forall table m.
  ( KVConnector (table Identity),
    FromJSON (table Identity),
    Serialize.Serialize (table Identity),
    L.MonadFlow m
  ) =>
  MeshConfig ->
  Text ->
  m (MeshResult (Maybe (Text, Bool, table Identity)))
getDataFromRedisForPKey meshCfg pKey = do
  res <- L.runKVDB (localKvRedis meshCfg) $ L.get (fromString $ T.unpack $ pKey)
  case res of
    Right (Just r) ->
      let (decodeResult, isLive) = decodeToField $ BSL.fromChunks [r]
       in case decodeResult of
            Right [decodeRes] -> return . Right . Just $ (pKey, isLive, decodeRes)
            Right _ -> return . Right $ Nothing -- Something went wrong
            Left e -> return $ Left e
    Right Nothing -> do
      let traceMsg = "redis_fetch_noexist: Could not find key: " <> show pKey
      L.logWarningT "getCacheWithHash" traceMsg
      return $ Right Nothing
    Left e -> return $ Left $ RedisError $ (show e <> " for key: " <> show pKey <> " in getDataFromRedisForPKey")

slotMap :: SMap.Map DR.HashSlot [ByteString]
slotMap = SMap.empty

groupKeysBySlot :: [ByteString] -> [[ByteString]]
groupKeysBySlot keys' =
  let slotMap' = slotMap
      result = foldl' (\acc key -> insertKeyIntoMap key acc) slotMap' keys'
   in SMap.elems result
  where
    insertKeyIntoMap key acc =
      let slot = L.keyToSlot key -- Assuming L contains the keyToSlot function
          slotMap'' =
            if keyExists slot acc
              then insertedMap slot (key : valuesForKey slot acc) acc
              else insertedMap slot [key] acc
       in slotMap''
      where
        keyExists = SMap.member
        valuesForKey slot acc' = DM.fromJust $ SMap.lookup slot acc'
        insertedMap = SMap.insert

getDataFromPKeysRedisHelper ::
  forall table m.
  ( KVConnector (table Identity),
    FromJSON (table Identity),
    Serialize.Serialize (table Identity),
    L.MonadFlow m
  ) =>
  Either KVDBReply [(Maybe ByteString)] ->
  m (MeshResult ([table Identity], [table Identity]))
getDataFromPKeysRedisHelper redisResult = do
  result <- processResults [] [] redisResult
  pure $ case result of
    Right (liveAcc, deadAcc) -> Right (reverse liveAcc, reverse deadAcc)
    Left e -> Left e
  where
    processResults liveAcc deadAcc (Right []) = pure $ Right (liveAcc, deadAcc)
    processResults liveAcc deadAcc (Right (Nothing : xs)) = processResults liveAcc deadAcc (Right xs)
    processResults liveAcc deadAcc (Right (Just r : xs)) = do
      let (decodeResult, isLive) = decodeToField $ BSL.fromChunks [r]
      case decodeResult of
        Right decodeRes ->
          if isLive
            then processResults (decodeRes ++ liveAcc) deadAcc (Right xs)
            else processResults liveAcc (decodeRes ++ deadAcc) (Right xs)
        Left e -> return $ Left e
    processResults _ _ (Left e) = return $ Left $ MRedisError e

getDataFromPKeysHelper ::
  forall table m.
  ( KVConnector (table Identity),
    FromJSON (table Identity),
    Serialize.Serialize (table Identity),
    L.MonadFlow m
  ) =>
  MeshConfig ->
  [[ByteString]] ->
  m (MeshResult ([table Identity], [table Identity]))
getDataFromPKeysHelper meshCfg pKeysList = do
  results <- mapM processKeyGroup pKeysList
  pure $ case sequence results of
    Right pairs ->
      let (allLive, allDead) = unzip pairs
       in Right (concat allLive, concat allDead)
    Left e -> Left e
  where
    processKeyGroup pKey = do
      res <- L.runKVDB (localKvRedis meshCfg) $ L.mget (fromString . T.unpack . decodeUtf8 <$> pKey)
      getDataFromPKeysRedisHelper res

getDataFromPKeysHelperAsync ::
  forall table m.
  ( KVConnector (table Identity),
    FromJSON (table Identity),
    Serialize.Serialize (table Identity),
    L.MonadFlow m
  ) =>
  MeshConfig ->
  [[ByteString]] ->
  m (MeshResult ([table Identity], [table Identity]))
getDataFromPKeysHelperAsync _ [] = pure $ Right ([], [])
getDataFromPKeysHelperAsync meshCfg pKeysList = do
  resList <- mapM callAsyncMget pKeysList
  results <- awaitAll resList
  processResults results
  where
    callAsyncMget pKeys =
      L.awaitableFork $
        L.runKVDB (localKvRedis meshCfg) $
          L.mget (fromString . T.unpack . decodeUtf8 <$> pKeys)

    awaitAll = mapM (L.await Nothing)

    processResults results = do
      pairs <- mapM processResult results
      pure $ case sequence pairs of
        Right allPairs ->
          let (allLive, allDead) = unzip allPairs
           in Right (concat allLive, concat allDead)
        Left e -> Left e

    processResult res = case res of
      Left e -> pure $ Left (RedisPipelineError (show e))
      Right redisRes -> getDataFromPKeysRedisHelper redisRes

getDataFromPKeysRedis' ::
  forall table m.
  ( KVConnector (table Identity),
    FromJSON (table Identity),
    Serialize.Serialize (table Identity),
    L.MonadFlow m
  ) =>
  MeshConfig ->
  [ByteString] ->
  m (MeshResult ([table Identity], [table Identity]))
getDataFromPKeysRedis' _ [] = pure $ Right ([], [])
getDataFromPKeysRedis' meshCfg pKeys = do
  let groupedKeys = groupKeysBySlot pKeys
      (startShard, endShard) = meshCfg.tableShardModRange
  if abs (endShard - startShard) <= 20 -- to avoid the parallelism overhead
    then getDataFromPKeysHelperAsync meshCfg groupedKeys
    else getDataFromPKeysHelper meshCfg groupedKeys

getDataFromPKeysRedis ::
  forall table m.
  ( KVConnector (table Identity),
    FromJSON (table Identity),
    Serialize.Serialize (table Identity),
    L.MonadFlow m
  ) =>
  Text ->
  [ByteString] ->
  m (MeshResult ([table Identity], [table Identity]))
getDataFromPKeysRedis _ [] = pure $ Right ([], [])
getDataFromPKeysRedis redisConn (pKey : pKeys) = do
  res <- L.runKVDB redisConn $ L.get (fromString $ T.unpack $ decodeUtf8 pKey)
  case res of
    Right (Just r) -> do
      let (decodeResult, isLive) = decodeToField $ BSL.fromChunks [r]
      case decodeResult of
        Right decodeRes -> do
          remainingPKeysResult <- getDataFromPKeysRedis redisConn pKeys
          case remainingPKeysResult of
            Right remainingResult -> do
              if isLive
                then return $ Right (decodeRes ++ (fst remainingResult), snd remainingResult)
                else return $ Right (fst remainingResult, decodeRes ++ (snd remainingResult))
            Left err -> return $ Left err
        Left e -> do
          -- to handle the case where the key is not found in the redis and log the error
          L.logErrorT "getDataFromPKeysRedis" $ "Error while decoding: " <> show e
          return $ Right ([], [])
    Right Nothing -> getDataFromPKeysRedis redisConn pKeys
    Left e -> return $ Left $ RedisError $ (show e <> " for key: " <> show (pKey : pKeys))

------------- KEY UTILS ------------------

keyDelim :: Text
keyDelim = "_"

getPKeyWithShard :: forall table. (KVConnector (table Identity)) => table Identity -> Text -> (Int, Int) -> Text
getPKeyWithShard table redisKeyPrefix tableShardModRange =
  let pKey = getLookupKeyByPKey redisKeyPrefix table
   in pKey <> getShardedHashTag tableShardModRange pKey

getLookupKeyByPKey :: forall table. (KVConnector (table Identity)) => Text -> table Identity -> Text
getLookupKeyByPKey redisKeyPrefix table = do
  let tName = tableName @(table Identity)
  let (PKey k) = primaryKey table
  let lookupKey = getSortedKey k
  redisKeyPrefix <> tName <> keyDelim <> lookupKey

getSecondaryLookupKeys :: forall table. (KVConnector (table Identity)) => Text -> table Identity -> [Text]
getSecondaryLookupKeys redisKeyPrefix table = do
  let tName = tableName @(table Identity)
  let skeys = secondaryKeysFiltered table
  let tupList = map (\(SKey s) -> s) skeys
  let list = map (\x -> redisKeyPrefix <> tName <> keyDelim <> getSortedKey x) tupList
  list

secondaryKeysFiltered :: forall table. (KVConnector (table Identity)) => table Identity -> [SecondaryKey]
secondaryKeysFiltered table = filter filterEmptyValues (secondaryKeys table)
  where
    filterEmptyValues :: SecondaryKey -> Bool
    filterEmptyValues (SKey sKeyPairs) = not $ any (\p -> snd p == "") sKeyPairs

skeyPairsCovered :: HM.HashMap Text SKeyFilter -> [(Text, Text)] -> Bool
skeyPairsCovered filters = all (\(k, v) -> maybe True (`skeyValueCovered` v) (HM.lookup k filters))

applySKeyFilters :: HM.HashMap Text SKeyFilter -> [SecondaryKey] -> [SecondaryKey]
applySKeyFilters filters
  | HM.null filters = id
  | otherwise = filter (\(SKey pairs) -> skeyPairsCovered filters pairs)

secondaryKeysWithFilters :: forall table. (KVConnector (table Identity)) => table Identity -> [SecondaryKey]
secondaryKeysWithFilters table = applySKeyFilters (skeyFilterMap @(table Identity)) (secondaryKeysFiltered table)

getSecondaryLookupKeysWithFilters :: forall table. (KVConnector (table Identity)) => Text -> table Identity -> [Text]
getSecondaryLookupKeysWithFilters redisKeyPrefix table =
  let tName = tableName @(table Identity)
   in map (\(SKey s) -> redisKeyPrefix <> tName <> keyDelim <> getSortedKey s) (secondaryKeysWithFilters table)

applyFPair :: (t -> b) -> (t, t) -> (b, b)
applyFPair f (x, y) = (f x, f y)

getPKeyAndValueList :: forall table. (HasCallStack, KVConnector (table Identity), A.ToJSON (table Identity)) => table Identity -> [(Text, A.Value)]
getPKeyAndValueList table = do
  let (PKey k) = primaryKey table
      keyValueList = sortBy (compare `on` fst) k
      rowObject = mkSQLObject table
  case rowObject of
    A.Object hm -> DL.foldl' (\acc x -> (go hm x) : acc) [] keyValueList
    _ -> error "Cannot work on row that isn't an Object"
  where
    go hm x = case AKM.lookup (AKey.fromText $ fst x) hm of
      Just val -> (fst x, val)
      Nothing -> error $ "Cannot find " <> (fst x) <> " field in the row"

-- Where clause that excludes this row by primary key: pk <> v, or for a composite key
-- NOT (a = x AND b = y) written as Or [a <> x, b <> y]. Left when a key value can't be parsed into
-- the table's column type.
getPKeyExclusionClause :: forall be table. (HasCallStack, KVConnector (table Identity), A.ToJSON (table Identity), MeshMeta be table) => table Identity -> Either String (Clause be table)
getPKeyExclusionClause table = do
  let (PKey keyValues) = primaryKey table
      row = A.toJSON table
  terms <- traverse (\(field, _) -> AT.parseEither (keyTerm field) row) keyValues
  pure $ case map notThisValue terms of
    [single] -> single
    several -> Or several
  where
    -- From toJSON, not mkSQLObject: mkSQLObject may hold SQL literals (quoted Text), which never match.
    keyTerm field = A.withObject "row" $ \row -> row A..: AKey.fromText field >>= (`parseFieldAndGetClause` field)
    notThisValue :: TermWrap be table -> Clause be table
    notThisValue (TermWrap col value) = Is col (Not (Eq value))

getSortedKey :: [(Text, Text)] -> Text
getSortedKey kvTup = do
  let sortArr = sortBy (compare `on` fst) kvTup
  let (appendedKeys, appendedValues) = applyFPair (T.intercalate "_") $ unzip sortArr
  appendedKeys <> "_" <> appendedValues

getShardedHashTag :: (Int, Int) -> Text -> Text
getShardedHashTag (start, modVal) key = do
  let slot = unsafeCoerce @_ @Word16 $ L.keyToSlot $ encodeUtf8 key
      streamShard = (fromIntegral start) + (slot `mod` (fromIntegral $ abs (modVal - start)))
  "{shard-" <> show streamShard <> "}"

------------------------------------------

getAutoIncId :: (L.MonadFlow m) => MeshConfig -> Text -> m (MeshResult Integer)
getAutoIncId meshCfg tName = do
  let key = (T.pack . quietSnake . T.unpack) tName <> "_auto_increment_id"
  mId <- L.runKVDB (localKvRedis meshCfg) $ L.incr $ encodeUtf8 key
  case mId of
    Right id_ -> return $ Right id_
    Left e -> return $ Left $ MRedisError e

unsafeJSONSetAutoIncId ::
  forall table m.
  (ToJSON (table Identity), FromJSON (table Identity), KVConnector (table Identity), L.MonadFlow m) =>
  MeshConfig ->
  table Identity ->
  m (MeshResult (table Identity))
unsafeJSONSetAutoIncId meshCfg obj = do
  let (PKey p) = primaryKey obj
  case p of
    [(field, _)] ->
      case A.toJSON obj of
        A.Object o -> do
          if AKM.member (AKey.fromText field) o
            then pure $ Right obj
            else do
              autoIncIdRes <- getAutoIncId meshCfg (tableName @(table Identity))
              case autoIncIdRes of
                Right value -> do
                  let jsonVal = A.toJSON value
                      newObj = A.Object (AKM.insert (AKey.fromText field) jsonVal o)
                  case resultToEither $ A.fromJSON newObj of
                    Right r -> pure $ Right r
                    Left e -> pure $ Left $ MDecodingError (show e)
                Left err -> pure $ Left err
        _ -> pure $ Left $ MDecodingError "Can't set AutoIncId value of JSON which isn't a object."
    _ -> pure $ Right obj

foldEither :: [Either a b] -> Either a [b]
foldEither [] = Right []
foldEither ((Left a) : _) = Left a
foldEither ((Right b) : xs) = mapRight ((:) b) (foldEither xs)

resultToEither :: A.Result a -> Either Text a
resultToEither (A.Success res) = Right res
resultToEither (A.Error e) = Left $ T.pack e

mergeKVAndDBResults :: KVConnector (table Identity) => Text -> [table Identity] -> [table Identity] -> [table Identity]
mergeKVAndDBResults redisKeyPrefix dbRows kvRows = do
  let kvPkeys = map (getLookupKeyByPKey redisKeyPrefix) kvRows
      uniqueDbRes = filter (\r -> (getLookupKeyByPKey redisKeyPrefix r) `notElem` kvPkeys) dbRows
  kvRows ++ uniqueDbRes

getUniqueDBRes :: KVConnector (table Identity) => Text -> [table Identity] -> [table Identity] -> [table Identity]
getUniqueDBRes redisKeyPrefix dbRows kvRows = do
  let kvPkeysSet = HS.fromList $ map (getLookupKeyByPKey redisKeyPrefix) kvRows
  filter (\r -> not $ HS.member (getLookupKeyByPKey redisKeyPrefix r) kvPkeysSet) dbRows

removeDeleteResults :: KVConnector (table Identity) => Text -> [table Identity] -> [table Identity] -> [table Identity]
removeDeleteResults redisKeyPrefix delRows rows = do
  let delPKeysSet = HS.fromList $ map (getLookupKeyByPKey redisKeyPrefix) delRows
      nonDelRows = filter (\r -> not $ HS.member (getLookupKeyByPKey redisKeyPrefix r) delPKeysSet) rows
  nonDelRows

getLatencyInMicroSeconds :: Integer -> Integer
getLatencyInMicroSeconds execTime = execTime `div` 1000000

---------------- Match where clauses -------------
findOneMatching :: B.Beamable table => Where be table -> [table Identity] -> Maybe (table Identity)
findOneMatching whereClause = find (`matchWhereClause` whereClause)

findAllMatching :: B.Beamable table => Where be table -> [table Identity] -> [table Identity]
findAllMatching whereClause = filter (`matchWhereClause` whereClause)

rowUpdatedAt :: ToJSON (table Identity) => table Identity -> Maybe UTCTime
rowUpdatedAt row = case A.toJSON row of
  A.Object obj -> AKM.lookup (AKey.fromString "updatedAt") obj >>= AT.parseMaybe A.parseJSON
  _ -> Nothing

-- Helper function to match and deduplicate rows from all Redis instances.
-- A row in both clouds is taken once, by primary key, before the where clause is applied;
-- the local copy wins unless the peer copy has a strictly later updatedAt.
matchAndDeduplicateKVRows :: (KVConnector (table Identity), ToJSON (table Identity), B.Beamable table) => MeshConfig -> Where be table -> [table Identity] -> [table Identity] -> [table Identity]
matchAndDeduplicateKVRows meshCfg whereClause localKvLiveRows peerKvLiveRows =
  let pkeyOf = getLookupKeyByPKey meshCfg.redisKeyPrefix
      peerByKey = HM.fromList (map (\r -> (pkeyOf r, r)) peerKvLiveRows)
      peerIsNewer peerRow localRow = case (rowUpdatedAt peerRow, rowUpdatedAt localRow) of
        (Just peerAt, Just localAt) -> peerAt > localAt
        _ -> False
      freshest localRow = case HM.lookup (pkeyOf localRow) peerByKey of
        Just peerRow | peerIsNewer peerRow localRow -> peerRow
        _ -> localRow
      uniquePeerRows = getUniqueDBRes meshCfg.redisKeyPrefix peerKvLiveRows localKvLiveRows
   in findAllMatching whereClause (map freshest localKvLiveRows ++ uniquePeerRows)

-- Helper function to deduplicate dead rows from all Redis instances
deduplicateKVDeadRows :: (KVConnector (table Identity)) => MeshConfig -> [table Identity] -> [table Identity] -> [table Identity]
deduplicateKVDeadRows meshCfg localKvDeadRows peerKvDeadRows =
  let uniquePeerDeadRows = getUniqueDBRes meshCfg.redisKeyPrefix peerKvDeadRows localKvDeadRows
   in localKvDeadRows ++ uniquePeerDeadRows

-- Connection names of every Redis other than the local one, in priority order
meshPeerConns :: MeshConfig -> [Text]
meshPeerConns meshCfg = DL.nub $ filter (/= localKvRedis meshCfg) (cloudPeers <> meshCfg.kvRedisMigrationPeers)
  where
    cloudPeers
      | meshCfg.multiCloudReadEnabled = map snd meshCfg.kvRedisClouds
      | otherwise = []

-- Single-row reads and updates see the other clouds whenever cloud-digit reading is on for the table,
-- without turning on the fan-out of the list reads.
rowPeerCfg :: MeshConfig -> MeshConfig
rowPeerCfg meshCfg
  | meshCfg.kvCloudCodeRouting = meshCfg {multiCloudReadEnabled = True}
  | otherwise = meshCfg

isMultiCloudRead :: MeshConfig -> Bool
isMultiCloudRead meshCfg = meshCfg.meshEnabled && not (null (meshPeerConns meshCfg))

localOnlyMeshConfig :: MeshConfig -> MeshConfig
localOnlyMeshConfig meshCfg = meshCfg {multiCloudReadEnabled = False, kvRedisMigrationPeers = []}

-- Helper function to create configs for multi-cloud Redis queries: local one plus one per peer cloud
createMultiCloudConfigs :: MeshConfig -> (MeshConfig, [(Text, MeshConfig)])
createMultiCloudConfigs meshCfg =
  (cloudConfigFor meshCfg (localKvRedis meshCfg), map (\conn -> (conn, cloudConfigFor meshCfg conn)) (meshPeerConns meshCfg))

cloudConfigFor :: MeshConfig -> Text -> MeshConfig
cloudConfigFor meshCfg conn
  | conn == localKvRedis meshCfg = localOnlyMeshConfig meshCfg
  | otherwise = (localOnlyMeshConfig meshCfg) {kvRedisClouds = singleCloudEntry}
  where
    singleCloudEntry = case filter ((== conn) . snd) meshCfg.kvRedisClouds of
      entry : _ -> [entry]
      [] -> [(-1, conn)]

-- Where the table's cloud-digit writing is on, a row is written to the cloud named by the digit on its primary key; with no tag, or with the
-- digit writing off for the table, to the local cloud. The returned config sees that cloud's Redis as its only, local one.
writeCfgFor :: forall table. KVConnector (table Identity) => MeshConfig -> table Identity -> MeshConfig
writeCfgFor meshCfg row
  | not meshCfg.kvCloudCodeWrite = meshCfg
  | otherwise = case taggedConn of
    Just conn | conn /= localKvRedis meshCfg -> cloudConfigFor meshCfg conn
    _ -> meshCfg
  where
    PKey keyFields = primaryKey row
    taggedConn = DM.listToMaybe [conn | (_, v) <- keyFields, Just conn <- [preferredConnForGuid meshCfg.kvRedisClouds v]]

pickCloudResult :: Text -> [(Text, MeshResult ([table Identity], [table Identity]))] -> (Text, MeshResult ([table Identity], [table Identity]))
pickCloudResult localConn results =
  case ( [x | x@(_, Right (live, _)) <- results, not (null live)],
         [x | x@(_, Left _) <- results],
         [x | x@(_, Right (_, dead)) <- results, not (null dead)]
       ) of
    (x : _, _, _) -> x
    (_, x : _, _) -> x
    (_, _, x : _) -> x
    _ -> (localConn, Right ([], []))

mergePeerKVRows :: (KVConnector (table Identity)) => MeshConfig -> [(Text, ([table Identity], [table Identity]))] -> ([table Identity], [table Identity])
mergePeerKVRows meshCfg = foldl' step ([], [])
  where
    step (liveAcc, deadAcc) (_, (live, dead)) =
      ( liveAcc ++ getUniqueDBRes meshCfg.redisKeyPrefix live liveAcc,
        deadAcc ++ getUniqueDBRes meshCfg.redisKeyPrefix dead deadAcc
      )

sequencePeerResults :: [(Text, MeshResult a)] -> MeshResult [(Text, a)]
sequencePeerResults = traverse (\(conn, res) -> (conn,) <$> res)

-- Helper function to extract and process multi-cloud Redis results
extractMultiCloudKVRows :: (KVConnector (table Identity)) => MeshConfig -> MeshResult ([table Identity], [table Identity]) -> [(Text, MeshResult ([table Identity], [table Identity]))] -> MeshResult ([table Identity], [table Identity], [table Identity], [table Identity])
extractMultiCloudKVRows meshCfg localKvRows peerKvRows = case (localKvRows, sequencePeerResults peerKvRows) of
  (Right localKvRes, Right peerKvRes) ->
    let (peerLive, peerDead) = mergePeerKVRows meshCfg peerKvRes
     in Right (fst localKvRes, snd localKvRes, peerLive, peerDead)
  (Left err, _) -> Left err
  (_, Left err) -> Left err

awaitAllKV :: (L.MonadFlow m) => [m (MeshResult a)] -> m [MeshResult a]
awaitAllKV actions = do
  awaitables <- mapM L.awaitableFork actions
  results <- mapM (L.await Nothing) awaitables
  pure $ map (either (Left . AsyncKVCallFailed . show) id) results

-- Helper function to run the local Redis and every peer Redis lookup in parallel
callKVPeersAsync :: (L.MonadFlow m) => m (MeshResult a) -> [(Text, m (MeshResult a))] -> m (MeshResult a, [(Text, MeshResult a)])
callKVPeersAsync localAction peerActions = do
  results <- awaitAllKV (localAction : map snd peerActions)
  case results of
    localRes : peerRes -> pure (localRes, zip (map fst peerActions) peerRes)
    [] -> pure (Left (AsyncKVCallFailed "no results"), [])

-- Helper function to run the local Redis, every peer Redis and the DB lookup in parallel
callMultiAsync :: (L.MonadFlow m) => m (MeshResult a) -> [(Text, m (MeshResult a))] -> m (Either DBError c) -> m (MeshResult a, [(Text, MeshResult a)], Either DBError c)
callMultiAsync localAction peerActions dbAction = do
  dbAwaitable <- L.awaitableFork dbAction
  (localRes, peerRes) <- callKVPeersAsync localAction peerActions
  dbRes <- L.await Nothing dbAwaitable
  pure (localRes, peerRes, either (Left . DBError AsyncDBCallFailed . show) id dbRes)

-- List reads with a tagged key in the filter ask that key's cloud first, and the other clouds only on an empty result when fallback is on
callKVPeersTargeted :: (L.MonadFlow m) => MeshConfig -> Maybe Text -> m (MeshResult ([a], [a])) -> [(Text, m (MeshResult ([a], [a])))] -> m (MeshResult ([a], [a]), [(Text, MeshResult ([a], [a]))])
callKVPeersTargeted meshCfg mbPreferred localAction peerActions
  | not meshCfg.kvTargetedListRead = callKVPeersAsync localAction peerActions
  | otherwise = case mbPreferred of
    Nothing -> callKVPeersAsync localAction peerActions
    Just preferred -> do
      let (firstActions, restActions) = DL.partition ((== preferred) . fst) peerActions
      res@(localRes, firstRes) <- callKVPeersAsync localAction firstActions
      if null restActions || not meshCfg.kvRedisCloudFallback || any (either (const False) (not . null . fst)) (localRes : map snd firstRes)
        then pure res
        else do
          restRes <- awaitAllKV (map snd restActions)
          pure (localRes, firstRes ++ zip (map fst restActions) restRes)

callMultiAsyncTargeted :: (L.MonadFlow m) => MeshConfig -> Maybe Text -> m (MeshResult ([a], [a])) -> [(Text, m (MeshResult ([a], [a])))] -> m (Either DBError c) -> m (MeshResult ([a], [a]), [(Text, MeshResult ([a], [a]))], Either DBError c)
callMultiAsyncTargeted meshCfg mbPreferred localAction peerActions dbAction = do
  dbAwaitable <- L.awaitableFork dbAction
  (localRes, peerRes) <- callKVPeersTargeted meshCfg mbPreferred localAction peerActions
  dbRes <- L.await Nothing dbAwaitable
  pure (localRes, peerRes, either (Left . DBError AsyncDBCallFailed . show) id dbRes)

preferredConnFromClause :: MeshConfig -> HM.HashMap Text Bool -> [[(Text, Text)]] -> Maybe Text
preferredConnFromClause meshCfg keyHashMap combinations
  | not meshCfg.kvCloudCodeRouting = Nothing
  | otherwise =
    DM.listToMaybe
      [ conn
        | combo <- combinations,
          (k, v) <- combo,
          HM.lookup k keyHashMap == Just True,
          Just conn <- [preferredConnForGuid meshCfg.kvRedisClouds v]
      ]

-- Like preferredConnFromClause, but a tagged value on a secondary key also names the cloud, for list reads by a key such as an entity id
preferredConnFromAnyKey :: MeshConfig -> HM.HashMap Text Bool -> [[(Text, Text)]] -> Maybe Text
preferredConnFromAnyKey meshCfg keyHashMap combinations
  | not meshCfg.kvCloudCodeRouting = Nothing
  | otherwise =
    DM.listToMaybe
      [ conn
        | combo <- combinations,
          (k, v) <- combo,
          HM.member k keyHashMap,
          Just conn <- [preferredConnForGuid meshCfg.kvRedisClouds v]
      ]

-- Order in which clouds are probed for a single row: the tagged cloud first, then the rest
cloudProbePlan :: MeshConfig -> Maybe Text -> (Text, [Text])
cloudProbePlan meshCfg mbPreferred =
  case probeOrder meshCfg mbPreferred of
    firstConn : restConns -> (firstConn, if meshCfg.kvRedisCloudFallback then restConns else filter (`elem` meshCfg.kvRedisMigrationPeers) restConns)
    [] -> (localKvRedis meshCfg, [])

probeOrder :: MeshConfig -> Maybe Text -> [Text]
probeOrder meshCfg mbPreferred =
  let allConns = localKvRedis meshCfg : meshPeerConns meshCfg
   in case mbPreferred of
        Just pref | pref `elem` allConns -> pref : filter (/= pref) allConns
        _ -> allConns

matchWhereClause :: B.Beamable table => table Identity -> [Clause be table] -> Bool
matchWhereClause row = all matchClauseQuery
  where
    matchClauseQuery = \case
      And queries -> all matchClauseQuery queries
      Or queries -> any matchClauseQuery queries
      Is column' term ->
        let column = fromColumnar' . column' . columnize
         in termQueryMatch (column row) term

termQueryMatch :: (Ord value, ToJSON value) => value -> Term be value -> Bool
termQueryMatch columnVal = \case
  In literals -> any (matchWithCaseInsensitive columnVal) literals
  Null -> isNothing columnVal
  Eq literal -> matchWithCaseInsensitive columnVal literal
  GreaterThan literal -> columnVal > literal
  GreaterThanOrEq literal -> columnVal >= literal
  LessThan literal -> columnVal < literal
  LessThanOrEq literal -> columnVal <= literal
  Not Null -> isJust columnVal
  Not (Eq literal) -> not $ matchWithCaseInsensitive columnVal literal
  Not term -> not (termQueryMatch columnVal term)
  _ -> error "Term query not supported"
  where
    matchWithCaseInsensitive c1 c2 =
      if c1 == c2
        then True
        else -- Fallback to case insensitive check (DB supports this)
        case (toJSON c1, toJSON c2) of
          (A.String s1, A.String s2) -> T.toLower s1 == T.toLower s2
          _ -> c1 == c2

-- | | Helper function to filter out rows based on where clause
--  || Do not use this as this is not efficient
getFilteredWhereClause :: forall be table. (B.Beamable table) => [table Identity] -> [Clause be table] -> [Clause be table]
getFilteredWhereClause rows = map matchClauseQuery
  where
    matchClauseQuery :: Clause be table -> Clause be table
    matchClauseQuery = \case
      And queries -> And $ map matchClauseQuery queries
      Or queries -> Or $ map matchClauseQuery queries
      Is column' term ->
        case term of
          In literals ->
            let colHashMap = SMap.fromList $ map (\row -> (fromColumnar' . column' . columnize $ row, True)) rows
                filteredLiterals = filter (`SMap.notMember` colHashMap) literals
             in Is column' (In filteredLiterals)
          _ -> Is column' term

toPico :: Int -> Fixed.Pico
toPico value = Fixed.MkFixed $ ((toInteger value) * 1000000000000)

getStreamName :: String -> Text
getStreamName shard = getConfigStreamBasename <> "-" <> (T.pack shard) <> ""

getRandomStream :: (L.MonadFlow m) => m Text
getRandomStream = do
  streamShard <- L.runIO' "random shard" $ randomRIO (1, getConfigStreamMaxShards)
  return $ getStreamName (show streamShard)

getConfigStreamNames :: [Text]
getConfigStreamNames = fmap (\shardNo -> getStreamName (show shardNo)) [1 .. getConfigStreamMaxShards]

getConfigStreamBasename :: Text
getConfigStreamBasename = fromMaybe "ConfigStream" $ lookupEnvT "CONFIG_STREAM_BASE_NAME"

getConfigStreamMaxShards :: Int
getConfigStreamMaxShards = fromMaybe 20 $ readMaybe =<< lookupEnvT @String "CONFIG_STREAM_MAX_SHARDS"

getConfigStreamLooperDelayInSec :: Int
getConfigStreamLooperDelayInSec = fromMaybe 5 $ readMaybe =<< lookupEnvT @String "CONFIG_STREAM_LOOPER_DELAY_IN_SEC"

getConfigEntryTtlJitterInSeconds :: Int
getConfigEntryTtlJitterInSeconds = fromMaybe 5 $ readMaybe =<< lookupEnvT @String "CONFIG_STREAM_TTL_JITTER_IN_SEC"

getConfigEntryBaseTtlInSeconds :: Int
getConfigEntryBaseTtlInSeconds = fromMaybe 10 $ readMaybe =<< lookupEnvT @String "CONFIG_STREAM_BASE_TTL_IN_SEC"

getConfigEntryNewTtl :: (L.MonadFlow m) => m LocalTime
getConfigEntryNewTtl = do
  currentTime <- L.getCurrentTimeUTC
  let jitterInSec = getConfigEntryTtlJitterInSeconds
      baseTtlInSec = getConfigEntryBaseTtlInSeconds
  noise <- L.runIO' "random seconds" $ randomRIO (1, jitterInSec)
  return $ addLocalTime (secondsToNominalDiffTime $ toPico (baseTtlInSec + noise)) currentTime

threadDelayMilisec :: Integer -> IO ()
threadDelayMilisec ms = threadDelay $ fromIntegral ms * 1000

meshModelTableEntityDescriptor ::
  forall table be.
  (Model be table, MeshMeta be table) =>
  B.DatabaseEntityDescriptor be (B.TableEntity table)
meshModelTableEntityDescriptor = let B.DatabaseEntity x = (meshModelTableEntity @table) in x

meshModelTableEntity ::
  forall table be db.
  (Model be table, MeshMeta be table) =>
  B.DatabaseEntity be db (B.TableEntity table)
meshModelTableEntity =
  let B.EntityModification modification = B.modifyTableFields (meshModelFieldModification @be @table)
   in appEndo modification $ B.DatabaseEntity $ B.dbEntityAuto (modelTableName @table)

toPSJSON :: forall be table. MeshMeta be table => (Text, A.Value) -> (Text, A.Value)
toPSJSON (k, v) = (k, SMap.findWithDefault id k (valueMapper @be @table) v)

decodeToField :: forall a. (FromJSON a, Serialize.Serialize a) => BSL.ByteString -> (MeshResult [a], Bool)
decodeToField val =
  let decodeRes = Encoding.decodeLiveOrDead val
   in case decodeRes of
        (isLive, byteString) ->
          let decodedMeshResult =
                let (h, v) = BSL.splitAt 4 byteString
                 in case h of
                      "CBOR" -> case Cereal.decodeLazy v of
                        Right r' -> Right [r']
                        Left _ -> case Cereal.decodeLazy v of
                          Right r'' -> Right r''
                          Left _ -> case Cereal.decodeLazy v of
                            Right r''' -> decodeField @a r'''
                            Left err' -> Left $ MDecodingError $ T.pack err'
                      "JSON" ->
                        case A.eitherDecode v of
                          Right r' -> decodeField @a r'
                          Left e -> Left $ MDecodingError $ T.pack e
                      _ ->
                        case A.eitherDecode val of
                          Right r' -> decodeField @a r'
                          Left e -> Left $ MDecodingError $ T.pack e
           in (decodedMeshResult, isLive)

decodeField :: forall a. (FromJSON a, Serialize.Serialize a) => A.Value -> MeshResult [a]
decodeField o@(A.Object _) =
  case A.eitherDecode @a $ A.encode o of
    Right r -> return [r]
    Left e -> Left $ MDecodingError $ T.pack e
decodeField o@(A.Array _) =
  mapLeft (MDecodingError . T.pack) $
    A.eitherDecode @[a] $ A.encode o
decodeField o =
  Left $
    MDecodingError
      ("Expected list or object but got '" <> T.pack (show o) <> "'.")

getFieldsAndValuesFromClause ::
  forall table be.
  (Model be table, MeshMeta be table) =>
  B.DatabaseEntityDescriptor be (B.TableEntity table) ->
  Clause be table ->
  [[(Text, Text)]]
getFieldsAndValuesFromClause dt = \case
  And cs -> foldl' processAnd [[]] $ map (getFieldsAndValuesFromClause dt) cs
  Or cs -> processOr cs
  Is column (Eq val) -> do
    let key = B._fieldName . fromColumnar' . column . columnize $ B.dbTableSettings dt
    [[(key, showVal . snd $ (toPSJSON @be @table) (key, A.toJSON val))]]
  Is column (In vals) -> do
    let key = B._fieldName . fromColumnar' . column . columnize $ B.dbTableSettings dt
    map (\val -> [(key, showVal . snd $ (toPSJSON @be @table) (key, A.toJSON val))]) vals
  _ -> []
  where
    processAnd xs [] = xs
    processAnd [] ys = ys
    processAnd xs ys = [x ++ y | x <- xs, y <- ys]
    processOr xs = concatMap (getFieldsAndValuesFromClause dt) xs

    showVal res = case res of
      A.String r -> r
      A.Number n -> T.pack $ show n
      A.Array l -> T.pack $ show l
      A.Object o -> T.pack $ show o
      A.Bool b -> T.pack $ show b
      A.Null -> T.pack ""

-- | The keyMap a given where-clause combination is allowed to use. A pinned (partial) key set is
--   written only for its pinned values, so an empty SMEMBERS on it is not evidence of "no rows"
--   and must never participate in the key-set intersection of 'getPrimaryKeyFromFieldsAndValues'.
--   Pinned fields are therefore a fallback only: if the clause has any regular (non-pinned) key,
--   all pinned fields are removed from the map; otherwise only pinned fields whose queried value
--   is actually pinned survive. Removed fields still apply later via in-app row matching.
validKeyMapForClause :: HM.HashMap Text [Text] -> HM.HashMap Text Bool -> [(Text, Text)] -> HM.HashMap Text Bool
validKeyMapForClause pinnedKeyHashMap keyHashMap fieldsAndValues
  | HM.null pinnedKeyHashMap = keyHashMap
  | hasRegularKey = foldr HM.delete keyHashMap (HM.keys pinnedKeyHashMap)
  | otherwise = foldr HM.delete keyHashMap uncoveredPinnedFields
  where
    isPinned k = HM.member k pinnedKeyHashMap
    hasRegularKey = any (\(k, _) -> HM.member k keyHashMap && not (isPinned k)) fieldsAndValues
    uncoveredPinnedFields = [k | (k, v) <- fieldsAndValues, maybe False (v `notElem`) (HM.lookup k pinnedKeyHashMap)]

validKeyMapForClauseWithFilters :: HM.HashMap Text SKeyFilter -> HM.HashMap Text [Text] -> HM.HashMap Text Bool -> [(Text, Text)] -> HM.HashMap Text Bool
validKeyMapForClauseWithFilters filters pinnedKeyHashMap keyHashMap fieldsAndValues =
  validKeyMapForClause pinnedKeyHashMap (dropSKeyFilteredKeys filters keyHashMap fieldsAndValues) fieldsAndValues

dropSKeyFilteredKeys :: HM.HashMap Text SKeyFilter -> HM.HashMap Text Bool -> [(Text, Text)] -> HM.HashMap Text Bool
dropSKeyFilteredKeys filters keyHashMap fieldsAndValues
  | HM.null filters || null uncoveredFields = keyHashMap
  | otherwise = HM.filterWithKey (\k isPrimary -> isPrimary || not (any (keyContainsField k) uncoveredFields)) keyHashMap
  where
    uncoveredFields = HM.keys (HM.filterWithKey fieldUncovered filters)
    fieldUncovered f skeyFilter =
      case [v | (k, v) <- fieldsAndValues, k == f] of
        [] -> any (\(k, _) -> keyContainsField k f) fieldsAndValues
        queriedValues -> any (not . skeyValueCovered skeyFilter) queriedValues
    keyContainsField k f = (keyDelim <> f <> keyDelim) `T.isInfixOf` (keyDelim <> k <> keyDelim)

getPrimaryKeyFromFieldsAndValues :: (L.MonadFlow m) => Text -> MeshConfig -> HM.HashMap Text Bool -> [(Text, Text)] -> m (MeshResult [ByteString])
getPrimaryKeyFromFieldsAndValues _ _ _ [] = pure $ Right []
getPrimaryKeyFromFieldsAndValues modelName meshCfg keyHashMap fieldsAndValues = do
  res <- foldEither <$> mapM getPrimaryKeyFromFieldAndValueHelper fieldsAndValues
  pure $ mapRight (intersectList . catMaybes) res
  where
    getPrimaryKeyFromFieldAndValueHelper (k, v) = do
      let constructedKey = meshCfg.redisKeyPrefix <> modelName <> "_" <> k <> "_" <> v
      case HM.lookup k keyHashMap of
        Just True -> pure $ Right $ Just [fromString $ T.unpack (constructedKey <> getShardedHashTag meshCfg.tableShardModRange constructedKey)]
        Just False -> do
          -- Check the local Redis first
          localRes <- L.runKVDB (localKvRedis meshCfg) $ L.smembers (fromString $ T.unpack constructedKey)
          case localRes of
            Left e -> pure $ Left $ RedisError $ (show e <> " for key: " <> show constructedKey)
            Right primaryKeys -> do
              observeSecondaryKeyElements modelName k (localKvRedis meshCfg) (length primaryKeys)
              if isMultiCloudRead meshCfg
                then do
                  peerResults <- awaitAllKV (map (\conn -> mapLeft (\e -> RedisError (show e <> " for secondary key: " <> show constructedKey)) <$> L.runKVDB conn (L.smembers (fromString $ T.unpack constructedKey))) (meshPeerConns meshCfg))
                  case sequence peerResults of
                    Left e -> pure $ Left e
                    Right peerKeys -> do
                      forM_ (zip (meshPeerConns meshCfg) peerKeys) $ \(conn, keys) -> observeSecondaryKeyElements modelName k conn (length keys)
                      pure $ Right $ Just (mkUniq (primaryKeys ++ concat peerKeys))
                else pure $ Right $ Just primaryKeys
        _ -> pure $ Right Nothing

    intersectList (x : y : xs) = intersectList (intersect x y : xs)
    intersectList (x : []) = x
    intersectList [] = []

filterPrimaryAndSecondaryKeys :: HM.HashMap Text Bool -> [(Text, Text)] -> [(Text, Text)]
filterPrimaryAndSecondaryKeys keyHashMap fieldsAndValues = filter (\(k, _) -> HM.member k keyHashMap) fieldsAndValues

getSecondaryKeyLength :: HM.HashMap Text Bool -> [(Text, Text)] -> Int
getSecondaryKeyLength keyHashMap = length . filter (\(k, _) -> HM.lookup k keyHashMap == Just False)

mkUniq :: Ord a => [a] -> [a] -- O(n log n)
mkUniq = Set.toList . Set.fromList

-- >>> map (T.intercalate "_") (nonEmptySubsequences ["id", "id2", "id3"])
-- ["id","id2","id_id2","id3","id_id3","id2_id3","id_id2_id3"]
nonEmptySubsequences :: [Text] -> [[Text]]
nonEmptySubsequences [] = []
nonEmptySubsequences (x : xs) = [x] : foldr f [] (nonEmptySubsequences xs)
  where
    f ys r = ys : (x : ys) : r

whereClauseDiffCheck ::
  forall be table m.
  ( L.MonadFlow m,
    Model be table,
    MeshMeta be table,
    KVConnector (table Identity)
  ) =>
  Where be table ->
  m (Maybe [[Text]])
whereClauseDiffCheck whereClause =
  if isWhereClauseDiffCheckEnabled
    then do
      let keyAndValueCombinations = getFieldsAndValuesFromClause meshModelTableEntityDescriptor (And whereClause)
          andCombinations = map (uncurry zip . applyFPair (map (T.intercalate "_") . sortOn (Down . length) . nonEmptySubsequences) . unzip . sort) keyAndValueCombinations
          keyHashMap = keyMap @(table Identity)
          failedKeys = catMaybes $ map (atMay keyAndValueCombinations) $ findIndices (checkForPrimaryOrSecondary keyHashMap) andCombinations
      if (not $ null failedKeys)
        then do
          let diffRes = map (map fst) failedKeys
          if null $ concat diffRes
            then pure Nothing
            else L.logInfoT "WHERE_DIFF_CHECK" (tableName @(table Identity) <> ": " <> show diffRes) $> Just diffRes
        else pure Nothing
    else pure Nothing
  where
    checkForPrimaryOrSecondary _ [] = True
    checkForPrimaryOrSecondary keyHashMap ((k, _) : xs) =
      case HM.member k keyHashMap of
        True -> False
        _ -> checkForPrimaryOrSecondary keyHashMap xs

isWhereClauseDiffCheckEnabled :: Bool
isWhereClauseDiffCheckEnabled = fromMaybe True $ readMaybe =<< lookupEnvT @String "IS_WHERE_CLAUSE_DIFF_CHECK_ENABLED"

isRecachingEnabled :: Bool
isRecachingEnabled = fromMaybe False $ readMaybe =<< lookupEnvT @String "IS_RECACHING_ENABLED"

isCachingDbFindEnabled :: Bool
isCachingDbFindEnabled = fromMaybe False $ readMaybe =<< lookupEnvT @String "IS_CACHING_DB_FIND_ENABLED"

isPipeliningEnabled :: Bool
isPipeliningEnabled = fromMaybe True $ readMaybe =<< lookupEnvT @String "enablePipelining"

shouldLogFindDBCallLogs :: Bool
shouldLogFindDBCallLogs = fromMaybe False $ readMaybe =<< lookupEnvT @String "IS_FIND_DB_LOGS_ENABLED"

redisCallsHardLimit :: Int
redisCallsHardLimit = fromMaybe 5000 $ readMaybe =<< lookupEnvT @String "REDIS_CALLS_HARD_LIMIT"

redisCallsSoftLimit :: Int
redisCallsSoftLimit = fromMaybe 2500 $ readMaybe =<< lookupEnvT @String "REDIS_CALLS_SOFT_LIMIT"

lengthOfLists :: [[a]] -> Int
lengthOfLists = foldl' (\acc el -> acc + length el) 0

isLogsEnabledForModel :: Text -> Bool
isLogsEnabledForModel modelName = do
  let env :: Text = fromMaybe "development" $ lookupEnvT "NODE_ENV"
  if env == "production"
    then do
      let enableModelList = fromMaybe [] $ readMaybe =<< lookupEnvT @String "IS_LOGS_ENABLED_FOR_MODEL"
      modelName `elem` enableModelList
    else True

logAndIncrementKVMetric :: (L.MonadFlow m, ToJSON a) => Bool -> Text -> Operation -> MeshResult a -> Int -> Text -> Integer -> Source -> Maybe [[Text]] -> m ()
logAndIncrementKVMetric shouldLogData action operation res latency model cpuLatency source mbDiffCheckRes = do
  apiTag <- L.getOptionLocal ApiTag
  mid <- L.getOptionLocal MerchantID
  let shouldLogData_ = isLogsEnabledForModel model && shouldLogData
  let dblog =
        DBLogEntry
          { _log_type = "DB",
            _action = action, -- For logprocessor
            _operation = operation,
            _data = case res of
              Left err -> A.String (T.pack $ show err)
              Right m -> if shouldLogData_ then A.toJSON m else A.Null,
            _latency = latency,
            _model = model,
            _cpuLatency = getLatencyInMicroSeconds cpuLatency,
            _source = source,
            _apiTag = apiTag,
            _merchant_id = mid,
            _whereDiffCheckRes = mbDiffCheckRes
          }
  if action == "FIND"
    then when shouldLogFindDBCallLogs $ logDb Log.Debug ("DB" :: Text) source action model latency dblog
    else logDb Log.Info ("DB" :: Text) source action model latency dblog
  when (source == KV) $ L.setLoggerContext "PROCESSED_THROUGH_KV" "True"
  incrementMetric KVAction dblog (isLeft res)

logDb :: (L.MonadFlow m, ToJSON val) => Log.LogLevel -> Text -> Source -> Log.Action -> Log.Entity -> Int -> val -> m ()
logDb logLevel tag source action entity latency message =
  L.evalLogger' $ L.masterLogger logLevel tag category (Just action) (Just entity) Nothing (Just $ toInteger latency) Nothing $ Log.Message Nothing (Just $ A.toJSON message)
  where
    category
      | source == KV = "REDIS"
      | source == SQL = "DB"
      | source == KV_AND_SQL = "REDIS_AND_DB"
      | source == IN_MEM = "INMEM"
      | otherwise = ""
