-- One row per published release in the window. The gap is computed before filtering,
-- so the first release in the window still measures its gap to the release before it.
with gaps as (
    select
        release_id,
        repo,
        tag_name,
        published_at,
        prerelease as is_prerelease,
        date_diff(
            'day',
            lag(published_at) over (partition by repo order by published_at),
            published_at
        ) as days_since_previous
    from {{ ref('stg_releases') }}
    where published_at is not null
)

select *
from gaps
where published_at >= '{{ var("window_start") }}'::timestamptz
