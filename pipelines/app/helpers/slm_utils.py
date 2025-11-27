import re

from elasticsearch import ApiError

from .elastic_utils import get_es_async_client
from .logs import logger
from .settings import settings


async def create_slm_policy(
    client,
    policy_name: str,
    schedule: str,
    snapshot_name: str,
    repository: str,
    indices: str = "*",
    include_global_state: bool = True,
    expire_after: str = "30d",
    min_count: int = 5,
    max_count: int = 50,
):
    body = {
        "schedule": schedule,
        "name": snapshot_name,
        "repository": repository,
        "config": {"indices": indices, "include_global_state": include_global_state},
        "retention": {
            "expire_after": expire_after,
            "min_count": min_count,
            "max_count": max_count,
        },
    }
    r = await client.slm.put_lifecycle(policy_id=policy_name, body=body)
    logger.info(
        f"SLM policy {policy_name} created with schedule {schedule} and indexes {indices}"
    )


async def check_slm_policy_exists(client, policy_name: str) -> bool:
    try:
        response = await client.slm.get_lifecycle(policy_id=policy_name)
        if policy_name in response:
            return True
    except Exception as e:
        if e.status_code == 404:
            return False
        else:
            raise e

    return False


async def check_producer_infra(client):
    # check if all elastic backup repos and SLM exists, if not create them
    logger.info("Validating Producer infrastructure")
    from elasticsearch import NotFoundError

    # 1) check if s3_backup_repo exists or create
    # 2) check if slm policy for s3 exists or create
    # 3) check if delta-index policy exists or create
    # Main backup and policy
    await client.nodes.reload_secure_settings()

    # 1. Main Backup Repo/SLM Setup
    # Create Repo to backup all except delta
    try:
        await client.snapshot.verify_repository(name=settings.backup_repo_name)
    except NotFoundError as e:
        logger.info(f"Repository {settings.backup_repo_name} not found creating it")
        await create_s3_repo(
            client=client,
            repo_name=settings.backup_repo_name,
            region="us-east-1",
            base_path=settings.backup_data_path,
            bucket=settings.snapshot_bucket,
            verify=True,
            read_only=False,
        )

    # Create SLM to backup white-listed datasets
    if not await check_slm_policy_exists(client, settings.backup_policy_name):
        # get latest version of whitelisted indexes
        indexes = [i["index"] for i in (await client.cat.indices(format="json")).body]
        indexes_to_backup = []
        for bck in settings.backup_indexes:
            max_version_index = max(
                (i for i in indexes if i.startswith(bck)),
                key=lambda x: x.split("-")[-1],
                default=None,
            )
            indexes_to_backup.append(max_version_index)
        logger.info(f"Creating Backup-SLM policy for {indexes_to_backup}")
        await create_slm_policy(
            client=client,
            policy_name=settings.backup_policy_name,
            schedule=settings.backup_policy_schedule,
            snapshot_name=settings.backup_snapshot_name,
            repository=settings.backup_repo_name,
            indices=",".join(indexes_to_backup),
        )

    # 2. Delta Tracker Index/Repo/SLM Setup
    if not await client.indices.exists(index=settings.delta_index_name):
        # This index only stores the deltas
        logger.info(f"Creating delta index {settings.delta_index_name}")
        await client.indices.create(index=settings.delta_index_name)

    try:
        # create repo to store the deltas if not exists
        await client.snapshot.verify_repository(name=settings.delta_repo_name)
    except NotFoundError as e:
        logger.info(f"Creating delta repo {settings.delta_repo_name}")
        await create_s3_repo(
            client=client,
            repo_name=settings.delta_repo_name,
            region="us-east-1",
            base_path=settings.delta_data_path,
            bucket=settings.snapshot_bucket,
            verify=True,
            read_only=False,
        )

    if not await check_slm_policy_exists(client, settings.delta_policy_name):
        # Executes once on January 1, 2099, should never execute only manually invoke by write_delta_index()
        # This slm backup policy is only for the delta index
        logger.info(f"Creating delta-SLM policy for {settings.delta_index_name}")
        await create_slm_policy(
            client,
            policy_name=settings.delta_policy_name,
            schedule=settings.delta_policy_schedule,
            snapshot_name=settings.delta_snapshot_name,
            repository=settings.delta_repo_name,
            indices=settings.delta_index_name,
        )

    await validate_s3_repo_config_on_es(client)
    await validate_repo_permissons(client)
    await validate_slms(client)
    logger.info("Infrastructure Producer check completed")


async def check_consumer_infra(client):
    logger.info("Validating Consumer Infrastructure")
    await validate_s3_repo_config_on_es(client)
    await validate_repo_permissons(client)
    await validate_slms(client)
    logger.info("Infrastructure Consumer check completed")


async def write_delta_index():
    # producer code
    # check if new Snapshot from main SLM has been created since last-time checked,
    # if yes, create entry to delta-index

    await write_index_state_record_to_delta_index(
        get_es_async_client(),
        settings.backup_repo_name,
        settings.delta_index_name,
        settings.delta_policy_name,
    )


async def write_index_state_record_to_delta_index(
    client, backup_repo_name, delta_index_name, delta_policy_name
):
    # producer code
    # Write the state of all indexes as a single record to the delta index, only ran maintained by producer/jsl-machine
    def convert_record(record, snapshot, end_time, end_time_milis):
        del record["pri"]
        del record["rep"]
        record["snapshot_name"] = snapshot
        record["snapshot_end_time"] = end_time
        record["snapshot_end_time_millis"] = end_time_milis
        record["docs.count"] = int(record["docs.count"])
        record["docs.deleted"] = int(record["docs.deleted"])
        return record

    # 1) get latest snapshot for from jsl remote backup repo
    snapshot_response = await client.snapshot.get(
        repository=backup_repo_name, snapshot="_all"
    )
    if len(snapshot_response["snapshots"]) == 0:
        logger.info(
            "No snapshots found, first backup has not started or completed yet."
        )
        return
    latest_backup_snap = snapshot_response["snapshots"][-1]

    # 2) get latest snapshot tracked in the delta index by searching customer local delta index
    latest_delta_record = await get_latest_delta_record(client, delta_index_name)

    # 3) if latest snapshot is newer than latest record, add it to delta index, otherwise do nothing
    if (
        latest_delta_record is None
        or latest_backup_snap["end_time_in_millis"]
        > latest_delta_record["snapshot_end_time_millis"]
    ):

        # Write the state of each index, but use the timestamp of the latest snapshot. Only for producer.
        # Also remove the pri and rep columns because issues can arise when saving them

        # Filter out the snapshot index with  highest version if multiple exist

        indexes_to_manage = [
            record["index"]
            for record in (await client.cat.indices(format="json"))
            if any(record["index"].startswith(b) for b in settings.backup_indexes)
        ]
        indexes_for_delta_tracking = []
        for alias in settings.backup_indexes:
            same_alias_indexes = [i for i in indexes_to_manage if i.startswith(alias)]
            if len(same_alias_indexes) > 0:
                indexes_for_delta_tracking.append(
                    max(same_alias_indexes, key=lambda x: x.split("-")[-1])
                )
            else:
                logger.warning(f"No index found for alias {alias} for SLM tracking")

        records_for_delta_tracking = [
            i
            for i in (await client.cat.indices(format="json"))
            if i["index"] in indexes_for_delta_tracking
        ]
        if len(records_for_delta_tracking) != len(settings.backup_indexes):
            logger.warning("Not all indexes found for delta tracking. ")
        document = [
            convert_record(
                record,
                latest_backup_snap["snapshot"],
                latest_backup_snap["end_time"],
                latest_backup_snap["end_time_in_millis"],
            )
            for record in records_for_delta_tracking
        ]

        # 4) add new snapshot to delta index and execute lifecycle policy
        logger.info(f"Writing indexes {indexes_for_delta_tracking} to delta index")
        await client.index(index=delta_index_name, body={"data": document})
        logger.info("Executing Delta SLM")
        await client.slm.execute_lifecycle(policy_id=delta_policy_name)
        logger.info("Added new snapshot to delta index ")
    else:
        logger.info("No new snapshot to add to delta index")


async def get_latest_delta_record(client, delta_index_name):
    delta_records = (
        await client.search(
            index=delta_index_name, body={"query": {"match_all": {}}}, size=1000
        )
    )["hits"]["hits"]
    if len(delta_records) > 0:
        all_data_records = [r["_source"]["data"][0] for r in delta_records]
        all_data_records = [
            r for r in all_data_records if "snapshot_end_time_millis" in r
        ]
        latest_record = max(
            all_data_records, key=lambda x: x["snapshot_end_time_millis"]
        )
    else:
        latest_record = None
    return latest_record


async def get_index_from_alias(client, alias_name):
    # an alias could point to mulitple indexes so we return list
    try:
        # Get index information associated with the alias asynchronously
        alias_info = await client.indices.get_alias(name=alias_name)

        # Extract the index names (there could be multiple)
        index_names = list(alias_info.keys())

        return index_names
    except Exception as e:
        logger.info(f"Error retrieving index for alias {alias_name}: {e}")
        return []


async def update_alias(client, new_index, alias_name):
    # Step 1: Get all indices with the specified alias
    existing_aliases = await client.indices.get_alias(name=alias_name, ignore=404)
    if "status" in existing_aliases.body and existing_aliases.body["status"] == 404:
        existing_aliases = {}
        logger.info(f"No existing aliases found for '{alias_name}'")
    else:
        logger.info(f"Existing aliases found for '{alias_name}': {existing_aliases}")
    actions = []

    # Step 2: Loop through all indices that have this alias and remove it if it's not the new index
    for index in existing_aliases:
        if index != new_index:
            actions.append({"remove": {"index": index, "alias": alias_name}})
            logger.info(f"Removing alias '{alias_name}' from index '{index}'")

    # Step 3: Add the alias to the new index
    actions.append({"add": {"index": new_index, "alias": alias_name}})
    logger.info(f"Adding alias '{alias_name}' to index '{new_index}'")

    # Step 4: Execute the update actions
    if actions:
        await client.indices.update_aliases(body={"actions": actions})
        logger.info(f"Alias '{alias_name}' updated successfully")


async def get_cluster_recovery_state(client):
    indices = [d["index"] for d in (await client.cat.indices(format="json")).body]
    updates = {}
    for i in indices:
        any_updates_ongoing = await check_if_any_active_recoveries(client, i)
        logger.info(
            f"Indexes updates for {i} initiated "
            f"with any_updates_ongoing={any_updates_ongoing}"
        )
        updates[i] = any_updates_ongoing
    return updates


async def perform_pending_hotswaps():
    """
    For every dataset
    1. Check if more than 1 version exist
        2. If yes, check if latest version is still loading
            3. If completed, hotswap --> Delete old index and update alias to latest version
    :return:
    """
    # Hotswap by changing alias
    # Check if any hotswap indexes exist
    performed_swaps = False
    client = get_es_async_client()
    all_indexes_in_db = [i["index"] for i in (await client.cat.indices(format="json"))]
    for alias in settings.backup_indexes:
        indexes_to_manage = [
            index for index in all_indexes_in_db if index.startswith(alias)
        ]
        if len(indexes_to_manage) <= 1:
            # We only need to manage if we have more than 1. Exactly 1 is fine and no hotswap required
            continue
        latest_index = max(indexes_to_manage, key=lambda x: int(x.split("-")[-1]))
        logger.info(f"More than 1 version of {alias} found={indexes_to_manage}")
        logger.info(f"Latest version of {alias} is {latest_index}")
        if await check_if_any_active_recoveries(client, latest_index):
            logger.info(
                f"Newer version {latest_index} is still syncing, will not hotswap"
            )
            continue
        # update alias to latest version
        logger.info(f"Index {latest_index} is ready, updating alias {alias}")
        await update_alias(client, latest_index, alias)
        # delete old indexes
        for index in indexes_to_manage:
            if index != latest_index:
                logger.info(f"Deleting old index {index}")
                await close_if_closable(client, index=index)
                await client.indices.delete(index=index)
        performed_swaps = True
    return performed_swaps


async def check_if_any_active_recoveries(client, index_name):
    try:
        # Fetch recovery states for all indices
        recoveries = await client.cat.recovery(format="json")
        if index_name == None:
            raise Exception("Invalid Index named passed for index recovery")
        # Filter for the given index and check if any recovery is not done
        for recovery in recoveries:
            if (
                recovery["index"] == index_name
                or recovery["index"] == "hotswap_" + index_name
            ) and recovery["stage"] != "done":
                return True  # Found an active recovery
        return False  # No active recoveries found
    except Exception as e:
        logger.error(f"Error checking recoveries for index {index_name}: {e}")
        return False


async def get_alias_or_prefixed_indexes(client, alias):
    alias_prefix_indexes = list(
        (await client.indices.get(index=f"{alias}*")).body.keys()
    )
    alias_index_name = await get_index_from_alias(client, alias)
    if isinstance(alias_index_name, list) and len(alias_index_name) > 0:
        return max(alias_index_name, key=lambda x: x.split("-")[-1])
    elif (
        isinstance(alias_index_name, list)
        and len(alias_index_name) == 0
        and alias_prefix_indexes
    ):
        return max(alias_prefix_indexes, key=lambda x: x.split("-")[-1])
    else:
        return None


async def update_kb_index(client, repo_name, index):
    """
    Given index, we update it if update available
        :param client:
        :param repo_name:
        :param index: must be in format <dataset name>-<version>.
                Should point to latest index derives from get_all_delta_records
                Do not use this for delta-index/ repo
        :return:
    """
    #   1) IF SAME VERSION IT SHOULD JUST load deltas. On Failure hotswap
    #   2) If same version/name but loaded from a different repo, it should hotswap
    #   3) If exist but not same version it should hotswap.
    #   4) Handle version upgrade on producer, update SLM policy to only backup new version

    logger.info(f"Updating index {index} with {repo_name}")
    new_version = index.split("-")[-1]
    alias = "-".join(index.split("-")[:-1])
    exact_index_exists = (await client.indices.exists(index=index)).body
    alias_index_name = await get_alias_or_prefixed_indexes(client, alias)
    alias_index_version = (
        alias_index_name.split("-")[-1] if isinstance(alias_index_name, str) else None
    )

    latest_snapshot = await get_latest_snapshot(client, repo_name, index)
    r = (await client.snapshot.get(repository=repo_name, snapshot=latest_snapshot)).body
    latest_snapshot_end_time = r["snapshots"][-1]["end_time_in_millis"]

    loaded_repo, loaded_snap, loaded_snap_end_time = None, None, None
    try:
        # If index already exist, check where it was loaded from and the age
        r = (await client.indices.recovery(index=index, pretty=True)).body
        sources = [s["source"] for s in r[index]["shards"]]
        # Sometimes source data mssingh and it just says {bootstrap_new_history_uuid : False}
        loaded_repo = list(set(s["repository"] for s in sources))[0]
        loaded_snap = list(set(s["snapshot"] for s in sources))[0]
        r = (
            await client.snapshot.get(repository=loaded_repo, snapshot=loaded_snap)
        ).body
        loaded_snap_end_time = r["snapshots"][-1]["end_time_in_millis"]
    except Exception as e:
        logger.info(
            f"Could not fetch restore metadata for {index} which is expected on the first time running on a clean environment error: {e}"
        )

    logger.info(
        f"Index {index} exists={exact_index_exists} with alias={alias_index_name}"
    )
    if await check_if_any_active_recoveries(client, index):
        logger.info(f"Index {index} is still syncing, will not update")
        return
    if alias_index_name and await check_if_any_active_recoveries(
        client, alias_index_name
    ):
        logger.info(
            f"Aliased index {alias_index_name} "
            f"with alias {alias} is still syncing, will not update"
        )
        return

    if loaded_repo != repo_name:
        # edge case, should be automatically handled later on
        pass

    if loaded_snap == latest_snapshot:
        logger.info(f"There is no new snapshot for {index}, nothing to update")
        return

    if not exact_index_exists and not alias_index_name:
        # 1) if not exist then no need to check for active recoveries, first time this index loaded
        logger.info("Case 1) Index or alias does not exist, loading latest snapshot")
        return await load_latest_snapshot(
            client=client,
            repo_name=repo_name,
            indices=index,
            use_hotswap_prefix=False,
        )

    if exact_index_exists and not alias_index_name:
        # 2) Index with same version exist, no alias. Reload deltas
        logger.info("Case 2) Index with same version exists but no alias dataset")
        return await load_latest_snapshot(
            client=client,
            repo_name=repo_name,
            indices=index,
            use_hotswap_prefix=False,
        )
    elif alias_index_name:
        # 3) Index with same alias exist, but none with same name. This means version difference. Hotswap
        logger.info("Case 3) Alias dataset exist")
        if int(alias_index_version) <= int(new_version):
            logger.info(
                f"Upgrading {index} for current {alias_index_name} {alias_index_version} <= {new_version} "
            )
            # No need for hotswap prefix
            return await load_latest_snapshot(
                client=client,
                repo_name=repo_name,
                indices=index,
                use_hotswap_prefix=False,
            )
        else:
            logger.info(
                f"Did not upgrade {index} because "
                f"for current {alias_index_name} {alias_index_version} > {new_version}"
            )
            return
    else:
        logger.info("Something went wrong, no index or alias found")
        return


async def get_all_delta_records(client, only_indexes=True):
    # Get all delta records from the delta index
    update_state = await get_cluster_recovery_state(client)
    if any(update_state.values()):
        logger.info(
            f"Updates are still ongoing, will not attempt to get all deta records. Update State: {update_state}"
        )
        return []
    # 1. Update the index (
    await load_latest_snapshot(
        client=client,
        repo_name=settings.delta_repo_name,
        indices=settings.delta_index_name,
    )

    # 2. Get the latest records
    delta_records = (
        await client.search(
            index=settings.delta_index_name,
            body={"query": {"match_all": {}}},
            size=1000,
        )
    )["hits"]["hits"]
    latest_record = await get_latest_delta_record(client, settings.delta_index_name)
    latest_snapshot_end_time = latest_record["snapshot_end_time_millis"]
    data = "no max index found"
    if len(delta_records) > 0:
        for r in delta_records:
            data = r["_source"]["data"][0]
            if data["snapshot_end_time_millis"] == latest_snapshot_end_time:
                data = r["_source"]["data"]
                break

    indexes = [d["index"] for d in data]
    indexes = [
        i for i in indexes if any(i.startswith(d) for d in settings.backup_indexes)
    ]
    return data


def compute_deltas(jsl_kb_state, customer_kb_state):
    def convert_size_to_bytes(size_str):
        size_str = size_str.lower()
        match = re.match(r"([0-9.]+)([a-z]+)", size_str)
        if match:
            size, unit = match.groups()
            size_units = {
                "b": 1,
                "kb": 1024,
                "mb": 1024 ** 2,
                "gb": 1024 ** 3,
                "tb": 1024 ** 4,
            }
            return int(float(size) * size_units.get(unit, 1))
        else:
            raise ValueError(f"Unexpected size format: {size_str}")

    def convert_bytes_to_largest_unit(size_bytes):
        size_units = ["b", "kb", "mb", "gb", "tb"]
        unit_index = 0
        size = size_bytes
        while size >= 1024 and unit_index < len(size_units) - 1:
            size /= 1024
            unit_index += 1
        return f"{int(size)}{size_units[unit_index]}"

    index_map = {item["index"]: item for item in customer_kb_state}
    deltas = []

    total_doc_count_delta = 0
    total_docs_deleted_delta = 0
    total_store_size_delta = 0

    for jsl_index in jsl_kb_state:
        index_name = jsl_index["index"]
        jsl_docs_count = int(jsl_index["docs.count"])
        jsl_docs_deleted = int(jsl_index["docs.deleted"])
        jsl_store_size = convert_size_to_bytes(jsl_index["store.size"])

        if index_name in index_map:
            cust_index = index_map[index_name]
            cust_docs_count = int(cust_index["docs.count"])
            cust_docs_deleted = int(cust_index["docs.deleted"])
            cust_store_size = convert_size_to_bytes(cust_index["store.size"])

            delta_docs_count = jsl_docs_count - cust_docs_count
            delta_docs_deleted = jsl_docs_deleted - cust_docs_deleted
            delta_store_size = jsl_store_size - cust_store_size
        else:
            delta_docs_count = jsl_docs_count
            delta_docs_deleted = jsl_docs_deleted
            delta_store_size = jsl_store_size

        deltas.append(
            {
                "index": index_name,
                "delta_docs_count": delta_docs_count,
                "delta_docs_deleted": delta_docs_deleted,
                "delta_store_size": convert_bytes_to_largest_unit(delta_store_size),
            }
        )

        total_doc_count_delta += delta_docs_count
        total_docs_deleted_delta += delta_docs_deleted
        total_store_size_delta += delta_store_size

    total_store_size_delta_str = convert_bytes_to_largest_unit(total_store_size_delta)

    return (
        deltas,
        total_doc_count_delta,
        total_docs_deleted_delta,
        total_store_size_delta_str,
    )


async def create_s3_repo(
    client,
    repo_name: str,
    base_path: str,
    bucket: str,
    elastic_s3_client: str = "default",
    region: str = "us-east-1",
    verify: bool = False,
    read_only: bool = False,
):
    repository = {
        "type": "s3",
        "settings": {
            "client": elastic_s3_client,
            "region": region,
            "base_path": base_path,
            "bucket": bucket,
            "read_only": "true" if read_only else "false",
        },
    }
    response = await client.snapshot.create_repository(
        name=repo_name, body=repository, verify=verify
    )
    logger.info(
        f"S3 Repository {repo_name} created with bucket {bucket} with read_only={read_only}"
    )
    return response


# Function to delete a snapshot repository
async def delete_repository(client, repo_name: str):
    try:
        await client.snapshot.delete_repository(name=repo_name)
        logger.info(f"Repository {repo_name} deleted")
    except:
        logger.info(f"Repository {repo_name} does not exist cannot delete")


async def close_if_closable(client, index):
    try:
        await client.indices.close(index=index)
    except Exception as e:
        logger.info(f"Index {index} already closed or not closable")


async def get_index_source_repo(client, index_name: str):
    # Fetch snapshot repository information
    snapshot_repos = await client.snapshot.get_repository()

    # Check if the index exists in any snapshot repository
    for repo_name in snapshot_repos:
        snapshots = await client.snapshot.get(repository=repo_name, snapshot="_all")
        for snapshot in snapshots["snapshots"]:
            if index_name in snapshot["indices"]:
                return repo_name

    # If not found in any snapshot, assume it's from the cluster
    return "Cluster"


async def perform_pending_slm_updates():
    client = get_es_async_client()
    # check if new version of Snapshot coverd by SLM policy has been created since last-time checked
    # if yes, update the SLM policy to only backup new version
    logger.info("Checking if SLM Backup policy needs update")
    if not await check_slm_policy_exists(client, settings.backup_policy_name):
        logger.info(
            f"SLM policy {settings.backup_policy_name} not found,"
            f" this should be setup by check_infra(), returning"
        )
        return
    slms = (await client.slm.get_lifecycle(policy_id=settings.backup_policy_name)).body

    # Get list of all indexes that could be managed, contains all versions of the indexes
    all_indexes = [
        index["index"] for index in (await client.cat.indices(format="json"))
    ]

    # Filter indexes that contain any of the substrings in settings.backup_indexes
    all_backup_indexes_in_prod_db = list(
        filter(
            lambda idx: any(p in idx for p in settings.backup_indexes),
            all_indexes,
        )
    )
    slm_info = slms[settings.backup_policy_name]
    current_slm_managed_indexes = slm_info["policy"]["config"]["indices"].split(",")
    new_indexes_exist = False
    new_slm_managed_indexes = []
    for alias in settings.backup_indexes:
        max_version_index = max(
            (i for i in all_backup_indexes_in_prod_db if i.startswith(alias)),
            key=lambda x: x.split("-")[-1],
            default=None,
        )
        if max_version_index not in current_slm_managed_indexes:
            new_indexes_exist = True
        new_slm_managed_indexes.append(max_version_index)

    # if sorted(','.join(new_slm_managed_indexes)) != sorted(','.join(current_slm_managed_indexes)):
    if new_indexes_exist == True:
        logger.info(
            f"New indexes found, updating SLM policy with indexes {new_slm_managed_indexes}"
        )
        await client.slm.delete_lifecycle(policy_id=settings.backup_policy_name)
        await create_slm_policy(
            client=client,
            policy_name=settings.backup_policy_name,
            schedule=settings.backup_policy_schedule,
            snapshot_name=settings.backup_snapshot_name,
            repository=settings.backup_repo_name,
            indices=",".join(new_slm_managed_indexes),
        )
    else:
        logger.info(
            f"No new indexes found, no SLM updates required "
            f"currently tracked indexe {current_slm_managed_indexes}"
        )
        return


async def get_latest_snapshot(client, repo_name, indices):
    logger.info(f"Fetching latest snapshot for {indices} from {repo_name}")
    await close_if_closable(client, index=indices)
    await delete_repository(client, repo_name)
    await create_s3_repo(
        client=client,
        repo_name=repo_name,
        region="us-east-1",
        base_path=("snapshots" if repo_name == "s3_backup_repo" else "snapshot_deltas"),
        bucket=settings.snapshot_bucket,
        read_only=True,
    )

    try:
        snapshots = await client.snapshot.get(repository=repo_name, snapshot="_all")
    except ApiError as err:
        logger.error(f"""Could not fetch Snapshot data from S3 Repo {repo_name}""")
        if (
            "error" in err.info
            and "caused_by" in err.info["error"]
            and "caused_by" in err.info["error"]["caused_by"]
            and "reason" in err.info["error"]["caused_by"]["caused_by"]
        ):
            if (
                "The AWS Access Key Id you provided does not exist in our records"
                in err.info["error"]["caused_by"]["caused_by"]["reason"]
            ):
                logger.error("Issues comes from bad AWS credentials most likely")
        logger.error("Full error:", str(err.info))
        raise Exception(f"Cannot Fetch latest Snapshot from S3 Repo {repo_name}")

    except Exception as err:
        logger.error(f"""Could not fetch Snapshot data from S3 Repo {repo_name}""")
        logger.error("Full error:", err)
        raise Exception(f"Cannot Fetch latest Snapshot from S3 Repo {repo_name}")

    if len(snapshots["snapshots"]) == 0:
        try:
            await client.indices.open(index=indices)
        except Exception as e:
            logger.info(f"Index {indices} already closed or not closable", e)
        logger.info(
            "No snapshots found, first backup has not started or completed yet."
        )
        return None
    latest_snapshot = snapshots["snapshots"][-1]["snapshot"]
    return latest_snapshot


async def load_latest_snapshot(client, repo_name, indices, use_hotswap_prefix=False):
    logger.info(
        f"Loading latest snapshot for {indices} from {repo_name} with hotswap={use_hotswap_prefix}"
    )
    latest_snapshot = await get_latest_snapshot(client, repo_name, indices)

    try:
        if isinstance(indices, str):
            [await close_if_closable(client, index=index) for index in [indices]]
        else:
            [await close_if_closable(client, index=index) for index in indices]

        body = {
            "indices": indices,
            "ignore_unavailable": True,
            "include_global_state": False,
        }

        if use_hotswap_prefix:
            # Match the entire index name
            body["rename_pattern"] = "(.+)"
            # Add "restored_" as a prefix to the restored indices
            body["rename_replacement"] = "hotswap_$1"
        restore_response = await client.snapshot.restore(
            repository=repo_name,
            snapshot=latest_snapshot,
            body=body,
        )
        await client.indices.open(index=indices)

        if use_hotswap_prefix:
            # Delete the original indices and replace
            # placeholder todo deprecate
            pass

    except Exception as e:
        logger.exception(f"Index {indices} failure to restore", e)
        raise e

    await client.indices.open(index=indices)
    return restore_response


async def update_all_indexes_procedure():
    logger.info("Trying to update all indexes...")
    client = get_es_async_client()
    # get all indices in jsl_kb
    try:

        # 1. Get indices at their latest version in Snap
        indices = [i["index"] for i in (await get_all_delta_records(client=client))]
        indexes_to_load = []
        for bck in settings.backup_indexes:
            max_versioned_index = max(
                (i for i in indices if i.startswith(bck)),
                key=lambda x: x.split("-")[-1],
                default=None,
            )
            if max_versioned_index:
                indexes_to_load.append(max_versioned_index)
            else:
                logger.info(
                    f"Could not find max versioned index for {bck}, potentially because of still running updates"
                )

        # 2. Attempt to update index
        for i in indexes_to_load:
            logger.info(f"Trying to update index {i}")
            try:
                await update_kb_index(
                    client=get_es_async_client(),
                    repo_name=settings.backup_repo_name,
                    index=i,
                )
                logger.info(f"Update for index={i} initiated successfully.")
            except Exception as e:
                logger.error(f"Error loading snapshot for index {i}: {e}")

        # 3. log any active recoveries
        for i in indexes_to_load:
            any_updates_ongoing = await check_if_any_active_recoveries(client, i)
            if any_updates_ongoing:
                logger.info(f"Updates for {i} are still ongoing")
            else:
                logger.info(f"Updates for {i} are completed")
        logger.info("Upgrade process completed successfully.")

    except Exception as e:
        logger.error(f"Error updating indexes: {e}")


async def get_s3_path_of_repo(client, repo_name: str):
    try:
        # Fetch repository details using the correct parameter
        repo_details = await client.snapshot.get_repository(name=repo_name)

        # Extract the S3 path details
        s3_path = None
        if repo_name in repo_details:
            settings = repo_details[repo_name].get("settings", {})
            bucket = settings.get("bucket")
            base_path = settings.get("base_path", "")

            if bucket:
                s3_path = (
                    f"s3://{bucket}/{base_path}" if base_path else f"s3://{bucket}"
                )

        # Print or return the S3 path
        if s3_path:
            return s3_path
        else:
            return None

    except Exception as e:
        return None


async def validate_s3_repo_config_on_es(client):
    elastic_s3_path = await get_s3_path_of_repo(client, settings.backup_repo_name)
    elastic_s3_path = (
        elastic_s3_path.replace("s3://", "")
        if isinstance(elastic_s3_path, str)
        else elastic_s3_path
    )
    expected_path = settings.snapshot_bucket + "/" + settings.backup_data_path

    if elastic_s3_path != expected_path:
        logger.error(
            f"Backup repo path is {elastic_s3_path}, but should be  {expected_path} !!!!"
        )
    elastic_s3_path = await get_s3_path_of_repo(client, settings.delta_repo_name)
    elastic_s3_path = (
        elastic_s3_path.replace("s3://", "")
        if isinstance(elastic_s3_path, str)
        else elastic_s3_path
    )
    expected_path = settings.snapshot_bucket + "/" + settings.delta_data_path

    if elastic_s3_path != expected_path:
        logger.error(
            f"Delta repo path is {elastic_s3_path}, but should be  {expected_path} !!!!"
        )


async def check_repo_permissions(client, repo_name: str):
    """
    Checks if the specified repository is configured as read-only or read-write.

    Args:
        client (Elasticsearch): The Elasticsearch client.
        repo_name (str): The name of the repository.

    Returns:
        str: 'read-write' if the repository is writable, 'read-only' if it is read-only.
    """
    try:
        # Fetch the repository settings
        repo_details = await client.snapshot.get_repository(name=repo_name)
        if repo_name in repo_details:
            settings = repo_details[repo_name].get("settings", {})
            read_only = settings.get("read_only", "false").lower() == "true"
            return "read-only" if read_only else "read-write"
        else:
            return None
    except Exception as e:
        return None


async def validate_repo_permissons(client):
    # Check permissions are correctly set for the repositories, producer should be read-write, consumer should be read-only
    permissions = await check_repo_permissions(client, settings.delta_repo_name)
    if permissions == "read-write" and not settings.is_producer_env:
        logger.error(
            f"The repository '{settings.delta_repo_name}' as BAD PERMISSION. Its {permissions} but should be read-only for consumer."
        )
    elif permissions == "read-only" and settings.is_producer_env:
        logger.error(
            f"The repository '{settings.delta_repo_name}' as BAD PERMISSION. Its {permissions} but should be read-write for producer."
        )
    elif not permissions:
        logger.error(
            f"The repository '{settings.delta_repo_name}' was not found could not validate permissions."
        )

    permissions = await check_repo_permissions(client, settings.backup_repo_name)
    if permissions == "read-write" and not settings.is_producer_env:
        logger.error(
            f"The repository '{settings.backup_repo_name}' as BAD PERMISSION. Its {permissions} but should be read-only for consumer."
        )
    elif permissions == "read-only" and settings.is_producer_env:
        logger.error(
            f"The repository '{settings.backup_repo_name}' as BAD PERMISSION. Its {permissions} but should be read-write for producer."
        )
    elif not permissions:
        logger.error(
            f"The repository '{settings.backup_repo_name}' was not found could not validate permissions."
        )


async def validate_slms(client):
    # Check if the SLM policies are correctly set up
    exist = await check_slm_policy_exists(client, settings.backup_policy_name)
    if not exist and settings.is_producer_env:
        logger.error(
            f"SLM policy '{settings.backup_policy_name}' not found but is required for producer env !!!!"
        )
    elif exist and not settings.is_producer_env:
        logger.error(
            f"SLM policy '{settings.backup_policy_name}' should not exist in consumer env !!!!"
        )

    exist = await check_slm_policy_exists(client, settings.delta_policy_name)
    if not exist and settings.is_producer_env:
        logger.error(
            f"SLM policy '{settings.delta_policy_name}' not found but is required for producer env !!!!"
        )
    elif exist and not settings.is_producer_env:
        logger.error(
            f"SLM policy '{settings.delta_policy_name}' should not exist in consumer env !!!!"
        )
