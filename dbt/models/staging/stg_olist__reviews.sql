with source as (select * from {{ source('raw_olist', 'order_reviews') }}),

renamed as (
    select
        review_id,
        order_id,
        review_score,
        review_comment_title,
        review_comment_message,
        (review_comment_message IS NOT NULL) as has_comment,
        review_creation_date,
        review_answer_timestamp,
        _loaded_at
    from source
)

select * from renamed
