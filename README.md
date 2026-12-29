# tap-redditads

`tap-redditads` is a Singer tap for the Reddit Ads API v3 (`ads-api.reddit.com/api/v3`).

## The `aria` branch

Built for Aria's runner (aria-singer-taps' `reddit_ads` connector):

- **Accounts:** `ad_account_ids` (any number; the legacy `account_id` is one more). Every stream is
  read once per ad account and every row carries `ad_account_id`.
- **Streams** (Fivetran's Reddit Ads tables and columns, plus ours):
  - Entities, every one each run, paged by `pagination.next_url`: `ad_accounts`
    (`GET /ad_accounts/{id}`), `campaigns`, `ad_groups`, `ads`, `custom_audiences`.
  - Tables made from those payloads (no request of their own when the entity stream syncs too; otherwise
    one list read per account): `targeting_community`, `targeting_geolocation`, `targeting_interest`,
    `targeting_keyword`, `targeting_custom_audience` (one row per value, `excluded` for the
    `excluded_` lists), `targeting_device`, `schedule`, `event_tracker`,
    `engagement_audience_campaign`, `engagement_audience_tracking_type`, `pixel_audience_targeting`.
  - Daily reports (`POST /ad_accounts/{id}/reports`, breakdowns `[<IDs>, DATE]`, the fields in
    `tap_redditads/fields.py`): `account_report`, `campaign_report`, `campaign_country_report`,
    `ad_group_report`, `ad_report`.
  - Conversions reports, one row per day x entity x `event_name` (x `action_source` for campaign and
    ad): `account_conversions_report`, `campaign_conversions_report`,
    `campaign_country_conversions_report`, `ad_group_conversions_report`, `ad_conversions_report`.
    Events are Reddit's standard ones and the account's name-keyed custom events (found once a run
    from its pixels' `last_fired_at`). Action sources come from `conversion_metrics`
    (`_app`, `_offline`, `_other` answers; WEBSITE is the plain field).
  - Reddit's catalogs, once a run (not per account): `geolocation`, `interest`, `time_zone`, and
    `community` (about 700k rows, some 700 requests: sync it only when its table is needed).
- **Fivetran's names:** every per-account row also has `account_id` (= `ad_account_id`). Fivetran columns Reddit's API v3 has nothing for
  are kept and always null: `is_processing`, `ads.search_term`, `targeting_min_age`/`_max_age`,
  `community.daily_impressions`, and the conversions reports' `*_attribution_window_*` (v3 reports
  under the account's attribution window only; they are null in Fivetran's tables too).
- **Legacy app install fields:** Reddit's answer documents `app_install_install_count` and the other
  unattributed counts Fivetran has, but its request enum no longer lists them. They are asked for;
  if Reddit refuses, the run asks again without them and logs `REPORT LEGACY FIELDS REFUSED`.
- **Report days** are the ad account's own (`time_zone_id`, as Reddit's Ads Manager shows them;
  `report_time_zone` overrides it). Each run reads from the account's `date` bookmark less
  `lookback_days` (30: Reddit restates recent days as conversions arrive), in windows of
  `report_window_days`, through `end_date` or the account's today.
- **Money:** `spend` (an integer), `cpc`, `ecpm`, `cpv` and the `*_ecpa` / `ecpa` columns are in
  microcurrency (millionths of the account's currency), as Reddit sends them and Fivetran writes them.
- **Times:** `campaigns` and `ad_groups` `start_time` / `end_time` are date-times (TIMESTAMP), as Fivetran types them.
- **Auth:** `client_id`, `client_secret` and a permanent `refresh_token` (authorization code flow,
  `duration=permanent`, scope `adsread`); one access token a run, minted again on a 401. A refused
  refresh token fails with `invalid_grant`.
- Objects and lists (targeting, schedule, excluded_communities, ...) are written as JSON text.
- Schemas come from Reddit's OpenAPI document: `python scripts/build_schemas.py openapi.json`.

Built with the [Meltano Tap SDK](https://sdk.meltano.com) for Singer Taps.

## Installation

Install from GitHub:

```bash
pipx install git+https://github.com/Ella6882/tap-redditads.git@main
```

## Configuration

### Accepted Config Options

# `tap-redditads`

RedditAds tap class.

Built with the [Meltano Singer SDK](https://sdk.meltano.com).

## Capabilities

* `catalog`
* `state`
* `discover`
* `about`
* `stream-maps`
* `schema-flattening`
* `batch`

## Supported Python Versions

* 3.8
* 3.9
* 3.10
* 3.11
* 3.12
* 3.13

## Settings

| Setting | Required | Default | Description |
|:--------|:--------:|:-------:|:------------|
| account_id | True     | None    | Account ID for Reddit Ads API. |
| api_url | False    | https://ads-api.reddit.com/api/v3/ad_accounts | URL for Reddit Ads API. |
| client_id | True     | None    | Client ID for Reddit Ads API. |
| client_secret | True     | None    | Client Secret for Reddit Ads API. |
| refresh_token | True     | None    | Refresh token for Reddit Ads API. |
| user_agent | True     | None    | A custom User-Agent header to send with each request. Format is {{Target platform}}:{{Unique app ID}}:{{Version string}} (by /u/{{Your Reddit username}}). |
| start_date | False    | 2023-01-01 | The earliest record date to sync. |
| stream_maps | False    | None    | Config object for stream maps capability. For more information check out [Stream Maps](https://sdk.meltano.com/en/latest/stream_maps.html). |
| stream_map_config | False    | None    | User-defined config values to be used within map expressions. |
| faker_config | False    | None    | Config for the [`Faker`](https://faker.readthedocs.io/en/master/) instance variable `fake` used within map expressions. Only applicable if the plugin specifies `faker` as an additional dependency (through the `singer-sdk` `faker` extra or directly). |
| faker_config.seed | False    | None    | Value to seed the Faker generator for deterministic output: https://faker.readthedocs.io/en/master/#seeding-the-generator |
| faker_config.locale | False    | None    | One or more LCID locale strings to produce localized output for: https://faker.readthedocs.io/en/master/#localization |
| flattening_enabled | False    | None    | 'True' to enable schema flattening and automatically expand nested properties. |
| flattening_max_depth | False    | None    | The max depth to flatten schemas. |
| batch_config | False    | None    | Configuration for BATCH message capabilities. |
| batch_config.encoding | False    | None    | Specifies the format and compression of the batch files. |
| batch_config.encoding.format | False    | None    | Format to use for batch files. |
| batch_config.encoding.compression | False    | None    | Compression format to use for batch files. |
| batch_config.storage | False    | None    | Defines the storage layer to use when writing batch files |
| batch_config.storage.root | False    | None    | Root path to use when writing batch files. |
| batch_config.storage.prefix | False    | None    | Prefix to use when writing batch files. |

A full list of supported settings and capabilities for this
tap is available by running:

```bash
tap-redditads --about
```

### Configure using environment variables

This Singer tap will automatically import any environment variables within the working directory's
`.env` if the `--config=ENV` is provided, such that config values will be considered if a matching
environment variable is set either in the terminal context or in the `.env` file.

### Source Authentication and Authorization

Read the documentation [here](https://ads-api.reddit.com/docs/v3/) on authentication and authorization to Reddit Ads.

Note that the reports stream is incremental and retrieves data from the previous day, as metrics can take up to 6 hours to stabilize.

## Usage

You can easily run `tap-redditads` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Tap Directly

```bash
tap-redditads --version
tap-redditads --help
tap-redditads --config CONFIG --discover > ./catalog.json
```

## Developer Resources

Follow these instructions to contribute to this project.

### Initialize your Development Environment

Prerequisites:

- Python 3.8+
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

### Create and Run Tests

Create tests within the `tests` subfolder and
  then run:

```bash
uv run pytest
```

You can also test the `tap-redditads` CLI interface directly using `uv run`:

```bash
uv run tap-redditads --help
```

### Testing with [Meltano](https://www.meltano.com)

_**Note:** This tap will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

Next, install Meltano (if you haven't already) and any needed plugins:

```bash
# Install meltano
pipx install meltano
# Initialize meltano within this directory
cd tap-redditads
meltano install
```

Now you can test and orchestrate using Meltano:

```bash
# Test invocation:
meltano invoke tap-redditads --version

# OR run a test ELT pipeline:
meltano run tap-redditads target-jsonl
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the SDK to
develop your own taps and targets.
