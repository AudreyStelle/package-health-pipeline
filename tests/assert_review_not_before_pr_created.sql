-- Fails if any review was submitted before its PR was created.
select r.review_id, r.pr_key, r.submitted_at, p.created_at
from {{ ref('stg_pr_reviews') }} r
join {{ ref('stg_pull_requests') }} p on r.pr_key = p.pr_key
where r.submitted_at < p.created_at
