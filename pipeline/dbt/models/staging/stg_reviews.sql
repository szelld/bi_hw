-- Értékelések. A review_id NEM egyedi a forrásban: review_id-nként a legutolsó válasz marad,
-- majd rendelésenként a legfrissebb értékelés. A többi sor okkal együtt a karanténba kerül.
with typed as (
    select
        review_id,
        order_id,
        review_score::int                                   as review_score,
        nullif(trim(review_comment_title), '')              as comment_title,
        nullif(trim(review_comment_message), '')            as comment_message,
        review_creation_date::timestamp                     as created_at,
        review_answer_timestamp::timestamp                  as answered_at,
        _loaded_at,
        _replay_day
    from {{ source('raw', 'order_reviews') }}
),

by_review as (
    select
        *,
        row_number() over (partition by review_id order by answered_at desc, order_id) as rn_review
    from typed
),

by_order as (
    select
        *,
        (rn_review = 1 and review_score between 1 and 5) as is_candidate,
        row_number() over (
            partition by order_id, (rn_review = 1 and review_score between 1 and 5)
            order by answered_at desc, review_id
        ) as rn_order
    from by_review
)

select
    review_id,
    order_id,
    review_score,
    comment_title,
    comment_message,
    (comment_message is not null) as has_comment,
    created_at,
    answered_at,
    _loaded_at,
    _replay_day,
    case
        when review_id is null or order_id is null then 'missing_key'
        when review_score is null or review_score not between 1 and 5 then 'score_out_of_range'
        when rn_review > 1 then 'duplicate_review_id'
        when is_candidate and rn_order > 1 then 'superseded_review_for_order'
    end as invalid_reason
from by_order
