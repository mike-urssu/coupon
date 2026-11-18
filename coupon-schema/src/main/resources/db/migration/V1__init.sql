CREATE TABLE coupon_event (
  id              bigserial PRIMARY KEY,
  name            text        NOT NULL,
  total_quantity  int         NOT NULL,
  issued_quantity int         NOT NULL DEFAULT 0,  -- DB 기준 발급 수. C baseline 판정과 consumer 상한 보장에 사용
  open_at         timestamptz NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE coupon (
  id        bigserial PRIMARY KEY,
  event_id  bigint      NOT NULL REFERENCES coupon_event(id),
  user_id   text        NOT NULL,
  issued_at timestamptz NOT NULL,
  UNIQUE (event_id, user_id)
);
