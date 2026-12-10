import json
import requests
import asyncio
import aiohttp
import aiofiles
import time
import multiprocessing as mp
import threading
from tqdm import tqdm
import os
from pathlib import Path
from typing import List, Dict, Any, Optional
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse, quote
from queue import Empty, Full

from cdislogging import get_logger

from werkzeug.security import safe_join

from gen3.index import Gen3Index
from gen3.utils import raise_for_status_and_print_error

logging = get_logger(__name__)


MAX_RETRIES = 3
DEFAULT_NUM_PARALLEL = 3
DEFAULT_MAX_CONCURRENT_REQUESTS = 300
DEFAULT_QUEUE_SIZE = 1000


class Gen3File:
    """For interacting with Gen3 file management features.

    A class for interacting with the Gen3 file download services.
    Supports getting presigned urls right now.

    Args:
        auth_provider (Gen3Auth): A Gen3Auth class instance.

    Examples:
        This generates the Gen3File class pointed at the sandbox commons while
        using the credentials.json downloaded from the commons profile page.

        >>> auth = Gen3Auth(refresh_file="credentials.json")
        ... file = Gen3File(auth)

    """

    def __init__(self, endpoint=None, auth_provider=None):
        # auth_provider legacy interface required endpoint as 1st arg
        self._auth_provider = auth_provider or endpoint
        self._endpoint = self._auth_provider.endpoint

    def get_presigned_url(self, guid, protocol=None):
        """Generates a presigned URL for a file.

        Retrieves a presigned url for a file giving access to a file for a limited time.

        Args:
            guid (str): The GUID for the object to retrieve.
            protocol (:obj:`str`, optional): The protocol to use for picking the available URL for generating the presigned URL.

        Examples:

            >>> Gen3File.get_presigned_url(query)

        """
        api_url = "{}/user/data/download/{}".format(self._endpoint, guid)
        if protocol:
            api_url += "?protocol={}".format(protocol)
        resp = requests.get(api_url, auth=self._auth_provider)
        raise_for_status_and_print_error(resp)

        return resp.json()

    def get_presigned_urls_batch(self, guids, protocol=None):
        """Get presigned URLs for multiple files efficiently.

        Args:
            guids (List[str]): List of GUIDs to get presigned URLs for
            protocol (str, optional): Protocol preference for URLs

        Returns:
            Dict[str, Dict]: Mapping of GUID to presigned URL response
        """
        results = {}
        for guid in guids:
            try:
                results[guid] = self.get_presigned_url(guid, protocol)
            except Exception as e:
                logging.error(f"Failed to get presigned URL for {guid}: {e}")
                results[guid] = None
        return results

    def delete_file(self, guid):
        """
        This method is DEPRECATED. Use delete_file_locations() instead.
        Delete all locations of a stored data file and remove its record from indexd

        Args:
            guid (str): provide a UUID for file id to delete
        Returns:
            text: requests.delete text result
        """
        print("This method is DEPRECATED. Use delete_file_locations() instead.")
        api_url = "{}/user/data/{}".format(self._endpoint, guid)
        output = requests.delete(api_url, auth=self._auth_provider).text

        return output

    def delete_file_locations(self, guid):
        """
        Delete all locations of a stored data file and remove its record from indexd

        Args:
            guid (str): provide a UUID for file id to delete
        Returns:
            requests.Response : requests.delete result
        """
        api_url = "{}/user/data/{}".format(self._endpoint, guid)
        output = requests.delete(api_url, auth=self._auth_provider)

        return output

    def upload_file(
        self, file_name, authz=None, protocol=None, expires_in=None, bucket=None
    ):
        """
        Get a presigned url for a file to upload

        Args:
            file_name (str): file_name to use for upload
            authz (list): authorization scope for the file as list of paths, optional.
            protocol (str): Storage protocol to use for upload: "s3", "az".
                If this isn't set, the default will be "s3"
            expires_in (int): Amount in seconds that the signed url will expire from datetime.utcnow().
                Be sure to use a positive integer.
                This value will also be treated as <= MAX_PRESIGNED_URL_TTL in the fence configuration.
            bucket (str): Bucket to upload to. The bucket must be configured in the Fence instance's
                `ALLOWED_DATA_UPLOAD_BUCKETS` setting. If not specified, Fence defaults to the
                `DATA_UPLOAD_BUCKET` setting.
        Returns:
            Document: json representation for the file upload
        """
        api_url = f"{self._endpoint}/user/data/upload"
        body = {}
        if protocol:
            body["protocol"] = protocol
        if authz:
            body["authz"] = authz
        if expires_in:
            body["expires_in"] = expires_in
        if file_name:
            body["file_name"] = file_name
        if bucket:
            body["bucket"] = bucket

        headers = {"Content-Type": "application/json"}
        resp = requests.post(
            api_url, auth=self._auth_provider, json=body, headers=headers
        )
        raise_for_status_and_print_error(resp)
        return resp.json()

    def _ensure_dirpath_exists(path: Path) -> Path:
        """Utility to create a directory if missing.
        Returns the path so that the call can be inlined in another call
        Args:
            path (Path): path to create
        Returns
            path of created directory
        """
        assert path
        out_path: Path = path

        if not out_path.exists():
            out_path.mkdir(parents=True, exist_ok=True)

        return out_path

    def download_single(self, object_id, path, protocol=None):
        """
        Download a single file using its GUID.

        Args:
            object_id (str): The file's unique ID
            path (str): Path to store the downloaded file at

        Returns:
            bool: True if download successful, False otherwise
        """
        try:
            url = self.get_presigned_url(object_id, protocol=protocol)
        except Exception as e:
            logging.critical(f"Unable to get a presigned URL for download: {e}")
            return False

        response = requests.get(url["url"], stream=True)
        if response.status_code != 200:
            logging.error(f"Response code: {response.status_code}")
            if response.status_code >= 500:
                for _ in range(MAX_RETRIES):
                    logging.info("Retrying now...")
                    # NOTE could be updated with exponential backoff
                    time.sleep(1)
                    response = requests.get(url["url"], stream=True)
                    if response.status_code == 200:
                        break
                if response.status_code != 200:
                    logging.critical("Response status not 200, try again later")
                    return False
            else:
                return False

        response.raise_for_status()

        total_size_in_bytes = int(response.headers.get("content-length"))
        total_downloaded = 0

        index = Gen3Index(self._auth_provider)
        record = index.get_record(object_id)

        filename = record["file_name"] or url["url"].split("?")[0].split("/")[-1]

        out_path = safe_join(path, filename)
        Gen3File._ensure_dirpath_exists(Path(os.path.dirname(out_path)))

        with open(out_path, "wb") as f:
            for data in response.iter_content(4096):
                total_downloaded += len(data)
                f.write(data)

        if total_size_in_bytes == total_downloaded:
            logging.info(f"File {filename} downloaded successfully")
        else:
            logging.error(f"File {filename} not downloaded successfully")
            return False

        return True

    def upload_file_to_guid(
        self, guid, file_name, protocol=None, expires_in=None, bucket=None
    ):
        """
        Get a presigned url for a file to upload to the specified existing GUID

        Args:
            file_name (str): file_name to use for upload
            protocol (str): Storage protocol to use for upload: "s3", "az".
                If this isn't set, the default will be "s3"
            expires_in (int): Amount in seconds that the signed url will expire from datetime.utcnow().
                Be sure to use a positive integer.
                This value will also be treated as <= MAX_PRESIGNED_URL_TTL in the fence configuration.
            bucket (str): Bucket to upload to. The bucket must be configured in the Fence instance's
                `ALLOWED_DATA_UPLOAD_BUCKETS` setting. If not specified, Fence defaults to the
                `DATA_UPLOAD_BUCKET` setting.
        Returns:
            Document: json representation for the file upload
        """
        url = f"{self._endpoint}/user/data/upload/{guid}"
        params = {}
        if protocol:
            params["protocol"] = protocol
        if expires_in:
            params["expires_in"] = expires_in
        if file_name:
            params["file_name"] = file_name
        if bucket:
            params["bucket"] = bucket

        url_parts = list(urlparse(url))
        query = dict(parse_qsl(url_parts[4]))
        query.update(params)
        url_parts[4] = urlencode(query)
        url = urlunparse(url_parts)

        resp = requests.get(url, auth=self._auth_provider)
        raise_for_status_and_print_error(resp)
        return resp.json()

    async def async_download_multiple(
        self,
        manifest_data,
        download_path=".",
        filename_format="original",
        protocol=None,
        max_concurrent_requests=DEFAULT_MAX_CONCURRENT_REQUESTS,
        num_processes=DEFAULT_NUM_PARALLEL,
        queue_size=DEFAULT_QUEUE_SIZE,
        skip_completed=False,
        rename=False,
        no_progress=False,
    ):
        """Asynchronously download multiple files using multiprocessing and queues."""
        if not manifest_data:
            return {"succeeded": [], "failed": [], "skipped": []}

        guids = []
        for item in manifest_data:
            guid = item.get("guid") or item.get("object_id")
            if guid:
                if "/" in guid:
                    guid = guid.split("/")[-1]
                guids.append(guid)

        if not guids:
            logging.error("No valid GUIDs found in manifest data")
            return {"succeeded": [], "failed": [], "skipped": []}

        output_dir = Gen3File._ensure_dirpath_exists(Path(download_path))

        input_queue = mp.Queue(maxsize=queue_size)
        output_queue = mp.Queue()

        worker_config = {
            "endpoint": self._endpoint,
            "auth_provider": self._auth_provider,
            "download_path": str(output_dir),
            "filename_format": filename_format,
            "protocol": protocol,
            "max_concurrent": max_concurrent_requests,
            "skip_completed": skip_completed,
            "rename": rename,
        }

        processes = []
        producer_thread = None
        stop_producer = threading.Event()

        try:
            for i in range(num_processes):
                p = mp.Process(
                    target=self._async_worker_process,
                    args=(input_queue, output_queue, worker_config, i),
                )
                p.start()
                processes.append(p)

            producer_thread = threading.Thread(
                target=self._guid_producer,
                args=(guids, input_queue, num_processes, stop_producer),
            )
            producer_thread.start()

            results = {"succeeded": [], "failed": [], "skipped": []}
            completed_count = 0

            if not no_progress:
                pbar = tqdm(total=len(guids), desc="Downloading")

            def record(batch_results):
                nonlocal completed_count
                for result in batch_results or []:
                    if result["status"] == "downloaded":
                        results["succeeded"].append(result["guid"])
                    elif result["status"] == "skipped":
                        results["skipped"].append(result["guid"])
                    else:
                        results["failed"].append(result["guid"])

                    completed_count += 1
                    if not no_progress:
                        pbar.update(1)

            while completed_count < len(guids):
                try:
                    record(output_queue.get(timeout=1.0))
                except Empty:
                    # Downloads can legitimately take longer than the poll
                    # interval, so only give up once every worker has exited.
                    if any(p.is_alive() for p in processes):
                        continue

                    # Workers are gone; collect anything they queued before exiting
                    while True:
                        try:
                            record(output_queue.get_nowait())
                        except Empty:
                            break

                    if completed_count < len(guids):
                        logging.error(
                            f"All worker processes exited before finishing "
                            f"({completed_count}/{len(guids)} results received)"
                        )
                    break
                except Exception as e:
                    logging.warning(
                        f"Error waiting for results ({completed_count}/{len(guids)}): {e}"
                    )

            if not no_progress:
                pbar.close()

            if producer_thread:
                stop_producer.set()
                producer_thread.join()

        except Exception as e:
            logging.error(f"Error in download: {e}")
            results = {"succeeded": [], "failed": [], "skipped": [], "error": str(e)}

        finally:
            for p in processes:
                if p.is_alive():
                    p.terminate()

                    p.join()
                    if p.is_alive():
                        p.kill()

        logging.info(
            f"Download complete: {len(results['succeeded'])} succeeded, "
            f"{len(results['failed'])} failed, {len(results['skipped'])} skipped"
        )
        return results

    def _guid_producer(self, guids, input_queue, num_processes, stop_event):
        def put(item):
            # input_queue is bounded, so a blocking put() would hang forever if
            # the workers died; poll instead so the consumer can stop us.
            while not stop_event.is_set():
                try:
                    input_queue.put(item, timeout=1.0)
                    return True
                except Full:
                    continue
            return False

        try:
            for guid in guids:
                if not put(guid):
                    return

        except Exception as e:
            logging.error(f"Error in producer: {e}")

        finally:
            # One sentinel per worker signals that there is no more work
            for _ in range(num_processes):
                if not put(None):
                    break

    @staticmethod
    def _async_worker_process(input_queue, output_queue, config, process_id):
        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(
                Gen3File._worker_main(input_queue, output_queue, config, process_id)
            )
        except Exception as e:
            logging.error(f"Error in worker process {process_id}: {e}")
        finally:
            try:
                loop.close()
            except Exception as e:
                logging.warning(f"Error closing event loop in worker {process_id}: {e}")

    @staticmethod
    async def _worker_main(input_queue, output_queue, config, process_id):
        endpoint = config["endpoint"]
        auth_provider = config["auth_provider"]
        download_path = Path(config["download_path"])
        filename_format = config["filename_format"]
        protocol = config["protocol"]
        max_concurrent = config["max_concurrent"]
        skip_completed = config["skip_completed"]
        rename = config["rename"]

        # Configure connector with optimized settings for large files
        timeout = aiohttp.ClientTimeout(total=None, connect=3600, sock_read=3600)
        connector = aiohttp.TCPConnector(
            limit=max_concurrent * 2,
            limit_per_host=max_concurrent,
            ttl_dns_cache=300,
            use_dns_cache=True,
            keepalive_timeout=3600,
            enable_cleanup_closed=True,
        )
        semaphore = asyncio.Semaphore(max_concurrent)

        async with aiohttp.ClientSession(
            connector=connector, timeout=timeout
        ) as session:
            while True:
                guid = input_queue.get()
                if guid is None:
                    break

                # Process single GUID as a batch of one
                try:
                    batch_results = await Gen3File._process_batch(
                        session,
                        [guid],
                        endpoint,
                        auth_provider,
                        download_path,
                        filename_format,
                        protocol,
                        semaphore,
                        skip_completed,
                        rename,
                    )
                    output_queue.put(batch_results)
                except Exception as e:
                    logging.error(
                        f"Worker {process_id}: Failed to process {guid} - {type(e).__name__}: {e}"
                    )
                    error_result = [{"guid": guid, "status": "failed", "error": str(e)}]
                    try:
                        output_queue.put(error_result)
                    except Exception as queue_error:
                        logging.error(
                            f"Worker {process_id}: Failed to send error result for {guid} - {type(queue_error).__name__}: {queue_error}"
                        )

    @staticmethod
    async def _process_batch(
        session,
        guids,
        endpoint,
        auth_provider,
        download_path,
        filename_format,
        protocol,
        semaphore,
        skip_completed,
        rename,
    ):
        """Process a batch of GUIDs for downloading."""
        batch_results = []
        for guid in guids:
            async with semaphore:
                result = await Gen3File._download_single_async(
                    session,
                    guid,
                    endpoint,
                    auth_provider,
                    download_path,
                    filename_format,
                    protocol,
                    semaphore,
                    skip_completed,
                    rename,
                )
                batch_results.append(result)
        return batch_results

    @staticmethod
    async def _download_single_async(
        session,
        guid,
        endpoint,
        auth_provider,
        download_path,
        filename_format,
        protocol,
        semaphore,
        skip_completed,
        rename,
    ):
        async with semaphore:
            try:
                metadata = await Gen3File._get_metadata(
                    session, guid, endpoint, auth_provider.get_access_token()
                )

                original_filename = metadata.get("file_name")
                filename = Gen3File._format_filename_static(
                    guid, original_filename, filename_format
                )
                # The file name comes from the server, so refuse names that would
                # land outside download_path (e.g. "../x" or an absolute path).
                safe_path = safe_join(str(download_path), filename)
                if safe_path is None:
                    return {
                        "guid": guid,
                        "status": "failed",
                        "error": f"Unsafe file name from server: {original_filename!r}",
                    }
                filepath = Path(safe_path)

                if skip_completed and filepath.exists():
                    return {
                        "guid": guid,
                        "status": "skipped",
                        "filepath": str(filepath),
                        "reason": "File already exists",
                    }

                filepath = Gen3File._handle_conflict_static(filepath, rename)

                presigned_data = await Gen3File._get_presigned_url_async(
                    session, guid, endpoint, auth_provider.get_access_token(), protocol
                )

                url = presigned_data.get("url")
                if not url:
                    return {
                        "guid": guid,
                        "status": "failed",
                        "error": "No URL in presigned data",
                    }

                filepath.parent.mkdir(parents=True, exist_ok=True)

                success = await Gen3File._download_content(session, url, guid, filepath)
                if success:
                    return {
                        "guid": guid,
                        "status": "downloaded",
                        "filepath": str(filepath),
                        "size": filepath.stat().st_size if filepath.exists() else 0,
                    }
                else:
                    return {
                        "guid": guid,
                        "status": "failed",
                        "error": "Download failed",
                    }

            except Exception as e:
                logging.error(f"Error downloading {guid}: {e}")
                return {
                    "guid": guid,
                    "status": "failed",
                    "error": str(e),
                }

    @staticmethod
    async def _get_metadata(session, guid, endpoint, auth_token):
        encoded_guid = quote(guid, safe="")
        api_url = f"{endpoint}/index/{encoded_guid}"
        headers = {"Authorization": f"Bearer {auth_token}"}

        try:
            async with session.get(
                api_url, headers=headers, timeout=aiohttp.ClientTimeout(total=3600)
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                raise Exception(
                    f"Failed to get metadata for {guid}: HTTP {resp.status}"
                )
        except aiohttp.ClientError as e:
            raise Exception(f"Network error getting metadata for {guid}: {e}")
        except asyncio.TimeoutError:
            raise Exception(f"Timeout getting metadata for {guid}")
        except Exception as e:
            if "Failed to get metadata" not in str(e):
                raise Exception(f"Unexpected error getting metadata for {guid}: {e}")
            raise

    @staticmethod
    async def _get_presigned_url_async(
        session, guid, endpoint, auth_token, protocol=None
    ):
        encoded_guid = quote(guid, safe="")
        api_url = f"{endpoint}/user/data/download/{encoded_guid}"
        headers = {"Authorization": f"Bearer {auth_token}"}

        if protocol:
            api_url += f"?protocol={protocol}"

        try:
            async with session.get(
                api_url, headers=headers, timeout=aiohttp.ClientTimeout(total=3600)
            ) as resp:
                if resp.status == 200:
                    return await resp.json()
                raise Exception(
                    f"Failed to get presigned URL for {guid}: HTTP {resp.status}"
                )
        except aiohttp.ClientError as e:
            raise Exception(f"Network error getting presigned URL for {guid}: {e}")
        except asyncio.TimeoutError:
            raise Exception(f"Timeout getting presigned URL for {guid}")
        except Exception as e:
            if "Failed to get presigned URL" not in str(e):
                raise Exception(
                    f"Unexpected error getting presigned URL for {guid}: {e}"
                )
            raise

    @staticmethod
    async def _download_content(session, url, guid, filepath):
        """Download content directly to file with optimized streaming."""
        try:
            async with session.get(
                url, timeout=aiohttp.ClientTimeout(total=None)
            ) as resp:
                if resp.status == 200:
                    async with aiofiles.open(filepath, "wb") as f:
                        chunk_size = 1024 * 1024
                        async for chunk in resp.content.iter_chunked(chunk_size):
                            await f.write(chunk)
                    return True
                logging.error(f"Download failed for {guid}: HTTP {resp.status}")
                return False
        except aiohttp.ClientError as e:
            logging.error(f"Network error downloading {guid}: {e}")
            return False
        except asyncio.TimeoutError:
            logging.error(f"Timeout downloading {guid}")
            return False
        except OSError as e:
            logging.error(f"File system error downloading {guid} to {filepath}: {e}")
            return False
        except Exception as e:
            logging.error(
                f"Unexpected error downloading {guid}: {type(e).__name__}: {e}"
            )
            return False

    @staticmethod
    def _format_filename_static(guid, original_filename, filename_format):
        if filename_format == "guid":
            return guid
        elif filename_format == "combined":
            if original_filename:
                name, ext = os.path.splitext(original_filename)
                return f"{name}_{guid}{ext}"
            return guid
        else:
            return original_filename or guid

    @staticmethod
    def _handle_conflict_static(filepath, rename):
        if not rename:
            if filepath.exists():
                logging.warning(f"File will be overwritten: {filepath}")
            return filepath

        if not filepath.exists():
            return filepath

        counter = 1
        name = filepath.stem
        ext = filepath.suffix
        parent = filepath.parent

        while True:
            new_path = parent / f"{name}_{counter}{ext}"
            if not new_path.exists():
                return new_path
            counter += 1
