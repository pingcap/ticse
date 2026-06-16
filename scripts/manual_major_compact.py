#!/usr/bin/env python3
#
# Manually trigger major compaction for regions on one TiKV store.

import argparse
import json
import logging
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


LOG = logging.getLogger("manual-major-compact")


class RequestError(RuntimeError):
    pass


def non_negative_float(value):
    try:
        parsed = float(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err
    if parsed < 0:
        raise argparse.ArgumentTypeError("value must be non-negative")
    return parsed


def positive_int(value):
    try:
        parsed = int(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err
    if parsed <= 0:
        raise argparse.ArgumentTypeError("value must be positive")
    return parsed


def non_negative_int(value):
    try:
        parsed = int(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err
    if parsed < 0:
        raise argparse.ArgumentTypeError("value must be non-negative")
    return parsed


def explicit_http_scheme(address):
    scheme = urllib.parse.urlsplit(address).scheme
    if scheme in ("http", "https"):
        return scheme
    if "://" in address:
        raise ValueError(f"unsupported URL scheme in address: {address}")
    return ""


def normalize_base_url(address, default_scheme):
    address = address.strip().rstrip("/")
    if not address:
        raise ValueError("empty address")
    if not explicit_http_scheme(address):
        address = f"{default_scheme}://{address}"
    return address


def has_tls_options(args):
    return bool(
        args.insecure_skip_verify
        or args.ca_path
        or args.cert_path
        or args.key_path
    )


def default_pd_scheme(args):
    for address in args.pd.split(","):
        if explicit_http_scheme(address.strip()) == "https":
            return "https"
    return "https" if has_tls_options(args) else "http"


def join_url(base_url, path, query=None):
    parts = urllib.parse.urlsplit(base_url)
    base_path = parts.path.rstrip("/")
    target_path = "/" + path.lstrip("/")
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, base_path + target_path, query or "", "")
    )


def pd_api_url(pd_base_url, endpoint):
    parts = urllib.parse.urlsplit(pd_base_url)
    endpoint_parts = urllib.parse.urlsplit(endpoint)
    base_path = parts.path.rstrip("/")
    if base_path.endswith("/pd/api/v1"):
        path = base_path + "/" + endpoint_parts.path.lstrip("/")
    else:
        path = base_path + "/pd/api/v1/" + endpoint_parts.path.lstrip("/")
    return urllib.parse.urlunsplit(
        (parts.scheme, parts.netloc, path, endpoint_parts.query, "")
    )


def build_ssl_context(args):
    if args.cert_path or args.key_path:
        if not args.cert_path or not args.key_path:
            raise ValueError("--cert-path and --key-path must be provided together")

    if args.insecure_skip_verify:
        context = ssl._create_unverified_context()
    elif args.ca_path:
        context = ssl.create_default_context(cafile=args.ca_path)
    elif args.cert_path:
        context = ssl.create_default_context()
    else:
        return None

    if args.cert_path:
        context.load_cert_chain(certfile=args.cert_path, keyfile=args.key_path)
    return context


def read_response(method, url, ssl_context, timeout):
    headers = {
        "Accept": "application/json",
        "User-Agent": "tikv-manual-major-compact/1.0",
    }
    data = b"" if method == "POST" else None
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(
            request, context=ssl_context, timeout=timeout
        ) as response:
            body = response.read().decode("utf-8", "replace")
            return response.status, body
    except urllib.error.HTTPError as err:
        body = err.read().decode("utf-8", "replace")
        raise RequestError(
            f"{method} {url} failed with HTTP {err.code}: {body[:1024]}"
        ) from err
    except urllib.error.URLError as err:
        raise RequestError(f"{method} {url} failed: {err}") from err


def read_json(method, url, ssl_context, timeout):
    status, body = read_response(method, url, ssl_context, timeout)
    try:
        return json.loads(body)
    except json.JSONDecodeError as err:
        raise RequestError(
            f"{method} {url} returned invalid JSON with HTTP {status}: {body[:1024]}"
        ) from err


def read_pd_json(pd_base_urls, endpoint, ssl_context, timeout):
    last_err = None
    for pd_base_url in pd_base_urls:
        url = pd_api_url(pd_base_url, endpoint)
        try:
            return read_json("GET", url, ssl_context, timeout)
        except RequestError as err:
            last_err = err
            LOG.warning("failed to query PD %s: %s", pd_base_url, err)
    raise last_err


def get_store_status_address(pd_base_urls, store_id, ssl_context, timeout):
    store_info = read_pd_json(pd_base_urls, f"/store/{store_id}", ssl_context, timeout)
    store = store_info.get("store", store_info)
    status_address = (
        store.get("status_address")
        or store.get("status-address")
        or store.get("address")
    )
    if not status_address:
        raise RequestError(f"store {store_id} has no status_address or address")
    return status_address


def get_store_region_ids(pd_base_urls, store_id, ssl_context, timeout):
    regions_info = read_pd_json(
        pd_base_urls,
        f"/regions/store/{store_id}?type=leader",
        ssl_context,
        timeout,
    )
    regions = regions_info.get("regions")
    if not isinstance(regions, list):
        raise RequestError("PD response does not contain a regions list")
    ids = []
    for region in regions:
        try:
            ids.append(int(region["id"]))
        except (KeyError, TypeError, ValueError) as err:
            raise RequestError(f"invalid region object from PD: {region}") from err
    return ids


def stat_value(stats, snake_name):
    kebab_name = snake_name.replace("_", "-")
    if snake_name in stats:
        return stats[snake_name]
    if kebab_name in stats:
        return stats[kebab_name]
    raise KeyError(snake_name)


def parse_region_stats(region_id, stats):
    try:
        active = stat_value(stats, "active")
        entries = int(stat_value(stats, "entries"))
        old_entries = int(stat_value(stats, "old_entries"))
    except (KeyError, TypeError, ValueError) as err:
        raise RequestError(
            f"region {region_id} stats miss active/entries/old_entries: {stats}"
        ) from err

    if isinstance(active, str):
        active = active.lower() == "true"
    if not isinstance(active, bool):
        raise RequestError(f"region {region_id} active is not boolean: {active}")
    return active, entries, old_entries


def trigger_major_compaction(status_base_url, region_id, ssl_context, timeout):
    query = urllib.parse.urlencode(
        {"major_compact": "true", "region_id": str(region_id)}
    )
    url = join_url(status_base_url, "/major-compact", query)
    _, body = read_response("POST", url, ssl_context, timeout)
    return body.strip()


def process_regions(args, status_base_url, region_ids, ssl_context):
    summary = {
        "total": len(region_ids),
        "would_trigger": 0,
        "triggered": 0,
        "trigger_failed": 0,
        "stats_failed": 0,
        "inactive": 0,
        "zero_total_entries": 0,
        "below_threshold": 0,
    }

    for index, region_id in enumerate(region_ids, start=1):
        stats_url = join_url(status_base_url, f"/kvengine/{region_id}")
        LOG.info("[%d/%d] checking region %d", index, len(region_ids), region_id)
        try:
            stats = read_json("GET", stats_url, ssl_context, args.timeout)
            active, entries, old_entries = parse_region_stats(region_id, stats)
        except RequestError as err:
            summary["stats_failed"] += 1
            LOG.error("region %d: failed to read stats: %s", region_id, err)
            continue

        total_entries = entries + old_entries
        if total_entries <= 0:
            summary["zero_total_entries"] += 1
            LOG.info(
                "region %d: skip because entries=%d old_entries=%d total_entries=%d active=%s",
                region_id,
                entries,
                old_entries,
                total_entries,
                active,
            )
            continue

        ratio = old_entries / total_entries
        LOG.info(
            "region %d: active=%s entries=%d old_entries=%d total_entries=%d "
            "ratio=%.6f threshold=%.6f",
            region_id,
            active,
            entries,
            old_entries,
            total_entries,
            ratio,
            args.old_ratio,
        )

        if not active:
            summary["inactive"] += 1
            continue
        if ratio <= args.old_ratio:
            summary["below_threshold"] += 1
            continue

        summary["would_trigger"] += 1
        if args.dry_run:
            LOG.info(
                "region %d: dry-run, would trigger major compaction",
                region_id,
            )
            continue

        try:
            response_body = trigger_major_compaction(
                status_base_url, region_id, ssl_context, args.timeout
            )
            summary["triggered"] += 1
            LOG.info(
                "region %d: triggered major compaction successfully: %s",
                region_id,
                response_body,
            )
        except RequestError as err:
            summary["trigger_failed"] += 1
            LOG.error("region %d: failed to trigger major compaction: %s", region_id, err)
            continue

        if args.interval > 0 and index < len(region_ids):
            LOG.info("sleeping %d seconds before next region", args.interval)
            time.sleep(args.interval)

    return summary


def parse_args(argv):
    parser = argparse.ArgumentParser(
        description=(
            "Trigger major compaction for TiKV regions whose "
            "old_entries / (entries + old_entries) ratio is high."
        )
    )
    parser.add_argument(
        "--pd",
        required=True,
        help="PD address. Use host:port, URL, or comma-separated addresses.",
    )
    parser.add_argument("--ca-path", default="", help="CA certificate path.")
    parser.add_argument("--cert-path", default="", help="Client certificate path.")
    parser.add_argument("--key-path", default="", help="Client private key path.")
    parser.add_argument("--store-id", required=True, type=positive_int, help="Store ID.")
    parser.add_argument(
        "--old-ratio",
        type=non_negative_float,
        default=0.3,
        help=(
            "Trigger when old_entries / (entries + old_entries) is greater "
            "than this ratio. Default: 0.3."
        ),
    )
    parser.add_argument(
        "--interval",
        type=non_negative_int,
        default=10,
        help="Seconds to wait after each successful trigger. Default: 10.",
    )
    parser.add_argument(
        "--timeout",
        type=positive_int,
        default=30,
        help="HTTP request timeout in seconds. Default: 30.",
    )
    parser.add_argument(
        "--insecure-skip-verify",
        action="store_true",
        help="Skip TLS certificate verification. Use only when the certificate cannot be verified.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Only print regions that would be compacted; do not send major-compact requests.",
    )
    return parser.parse_args(argv)


def main(argv):
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    try:
        ssl_context = build_ssl_context(args)
        pd_scheme = default_pd_scheme(args)
        pd_base_urls = [
            normalize_base_url(address, pd_scheme)
            for address in args.pd.split(",")
            if address.strip()
        ]
        if not pd_base_urls:
            raise ValueError("--pd must contain at least one address")

        LOG.info("fetching store %d information from PD", args.store_id)
        status_address = get_store_status_address(
            pd_base_urls, args.store_id, ssl_context, args.timeout
        )
        status_base_url = normalize_base_url(status_address, pd_scheme)
        LOG.info("store %d status address: %s", args.store_id, status_base_url)

        LOG.info("fetching leader regions for store %d from PD", args.store_id)
        region_ids = get_store_region_ids(
            pd_base_urls, args.store_id, ssl_context, args.timeout
        )
        LOG.info("loaded %d leader region IDs into memory", len(region_ids))
        if args.dry_run:
            LOG.info("dry-run enabled: no major compaction request will be sent")

        summary = process_regions(args, status_base_url, region_ids, ssl_context)
        LOG.info(
            "finished: total=%d would_trigger=%d triggered=%d trigger_failed=%d stats_failed=%d "
            "inactive=%d zero_total_entries=%d below_threshold=%d",
            summary["total"],
            summary["would_trigger"],
            summary["triggered"],
            summary["trigger_failed"],
            summary["stats_failed"],
            summary["inactive"],
            summary["zero_total_entries"],
            summary["below_threshold"],
        )
        return 0 if summary["trigger_failed"] == 0 and summary["stats_failed"] == 0 else 1
    except KeyboardInterrupt:
        LOG.warning("interrupted")
        return 130
    except Exception as err:
        LOG.error("%s", err)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
