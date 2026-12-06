"""
OBSTRACTS Connector
"""

import json
import traceback
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from random import uniform
from time import sleep
from urllib.parse import urljoin

import requests
from pycti import OpenCTIConnectorHelper
from settings import ConnectorSettings


class ObstractsException(Exception):
    pass


_REQUEST_TIMEOUT = (5, 30)
_MAX_ATTEMPTS = 3
_MAX_RETRY_WAIT = 30
_RETRYABLE_STATUS = {429, 502, 503, 504}


def _retry_delay(response, attempt):
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            return max(0, int(retry_after))
        except ValueError:
            try:
                due = parsedate_to_datetime(retry_after)
                return max(0, (due - datetime.now(UTC)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                pass
    return (2**attempt) + uniform(0, 0.5)


class ObstractsConnector:
    def __init__(self):
        """Read in config variables"""

        self.config = ConnectorSettings()
        self.helper = OpenCTIConnectorHelper(config=self.config.to_helper_config())
        self.base_url = str(self.config.obstracts.base_url).strip("/") + "/"
        self.api_key = self.config.obstracts.api_key.get_secret_value()
        self.feed_ids = self.config.obstracts.feed_ids
        self.days_to_backfill = self.config.obstracts.days_to_backfill

        self.session = requests.Session()
        self.session.headers = {
            "API-KEY": self.api_key,
        }

    def list_feeds(self):
        try:
            feeds = self.retrieve(
                "v1/feeds/", list_key="feeds", params=dict(show_only_my_feeds="true")
            )
            return [feed for feed in feeds]
        except Exception as e:
            self.helper.log_error("failed to fetch feeds")
            raise ObstractsException("failed to fetch feeds") from e

    def get_posts_after_last(self, feed, work_id):
        feed_id = feed["id"]
        self.helper.log_info("processing Feed(id={id}, title={title})".format_map(feed))
        run_started = datetime.now(UTC)
        feed_state = self._get_state()["feeds"].get(feed_id)
        if feed_state is None:
            updated_after = (
                run_started - timedelta(days=self.days_to_backfill)
            ).isoformat()
            self.set_feed_state(feed_id, last_updated=updated_after)
        else:
            updated_after = feed_state["latest_post_update_time"]
        feed_posts = self.retrieve(
            f"v1/feeds/{feed_id}/posts/",
            "posts",
            params=dict(
                updated_after=updated_after,
                sort="datetime_added_ascending",
                job_state="processed",
            ),
        )
        for post in feed_posts:
            self.process_post(feed_id, post, work_id)
        return run_started.isoformat()

    def process_post(self, feed_id, post: dict, work_id):
        post_id = post["id"]
        post_title = post["title"]
        post_name = f"Post(title={repr(post_title)}, id={post_id})"
        self.helper.log_info("Processing " + post_name)
        try:
            objects = self.retrieve(
                f"v1/feeds/{feed_id}/posts/{post_id}/objects/",
                list_key="objects",
                params=dict(ignore_embedded_sro="true"),
            )
            bundle = dict(
                type="bundle",
                id=f"bundle--{post_id}",
                objects=objects,
            )
            self.helper.send_stix2_bundle(json.dumps(bundle), work_id=work_id)
        except Exception as error:
            self.helper.log_error("could not process post " + post_name)
            raise ObstractsException(f"could not process post {post_id}") from error

    def _request_page(self, url, params):
        for attempt in range(_MAX_ATTEMPTS):
            try:
                response = self.session.get(
                    url, params=params, timeout=_REQUEST_TIMEOUT
                )
            except (requests.Timeout, requests.ConnectionError):
                if attempt == _MAX_ATTEMPTS - 1:
                    raise
                sleep((2**attempt) + uniform(0, 0.5))
                continue

            if (
                response.status_code not in _RETRYABLE_STATUS
                or attempt == _MAX_ATTEMPTS - 1
            ):
                response.raise_for_status()
                return response
            delay = _retry_delay(response, attempt)
            if delay > _MAX_RETRY_WAIT:
                response.raise_for_status()
            sleep(delay)

    def retrieve(self, path, list_key, params: dict = None):
        params = {**(params or {}), "page": 1, "page_size": 200}
        objects: list[dict] = []
        total_results_count = 9_000
        while len(objects) < total_results_count:
            resp = self._request_page(urljoin(self.base_url, path), params.copy())
            data = resp.json()
            total_results_count = data["total_results_count"]
            page = data[list_key]
            if not page and len(objects) < total_results_count:
                raise ObstractsException(f"incomplete pagination for {path}")
            objects.extend(page)
            params["page"] += 1
        self.helper.log_info(
            f"found {len(objects)} {list_key} at {path} with filters: {params}"
        )
        return objects

    def _run_once(self):
        self.helper.log_info("running as scheduled")
        for feed in self.list_feeds():
            feed_id = feed["id"]
            feed_title = feed["title"]
            if feed_id not in (self.feed_ids or [feed_id]):
                self.helper.log_info(
                    f"skipping feed with id (`{feed_id}`) not in config.obstracts.feed_ids"
                )
                continue
            with self._run_in_work(f"Feed: {feed_title} ({feed_id})") as work_id:
                self.helper.log_info(
                    f"processing Feed(id={feed_id}, title={feed_title})"
                )
                completed_watermark = self.get_posts_after_last(feed, work_id)
                self.set_feed_state(feed_id, last_updated=completed_watermark)
        self.set_feed_state(None, None)

    @contextmanager
    def _run_in_work(self, work_name: str):
        work_id = self.helper.api.work.initiate_work(self.helper.connect_id, work_name)
        message = "[OBSTRACTS] Work done"
        in_error = False
        try:
            yield work_id
        except Exception as e:
            self.helper.log_error(f"work failed: {e}")
            message = "[OBSTRACTS] Work failed - " + traceback.format_exc()
            in_error = True
        finally:
            self.helper.api.work.to_processed(
                work_id=work_id, message=message, in_error=in_error
            )

    def run_once(self):
        with self._run_in_work("Obstracts Connector Run"):
            self._run_once()

    def set_feed_state(self, feed_id, last_updated):
        state = self._get_state()
        if feed_id:
            feed_state: dict = state["feeds"].setdefault(feed_id, {})
            feed_state.update(latest_post_update_time=last_updated)
        state["last_run"] = datetime.now(UTC).isoformat()
        self.helper.last_run_datetime()
        self.helper.set_state(state)

    def _get_state(self) -> dict:
        state = self.helper.get_state()
        if not state or "feeds" not in state:
            state = {"feeds": {}}
        return state

    def run(self):
        self.helper.log_info("Starting Obstracts")
        self.helper.schedule_process(
            message_callback=self.run_once,
            duration_period=self.config.connector.duration_period.total_seconds(),
        )


if __name__ == "__main__":
    try:
        ObstractsConnector().run()
    except BaseException:
        traceback.print_exc()
        exit(1)
