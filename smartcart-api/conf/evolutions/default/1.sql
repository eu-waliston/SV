# --- !Ups
CREATE TABLE cart_items (
  id       BIGSERIAL PRIMARY KEY,
  user_id  VARCHAR(255) NOT NULL,
  item_id  VARCHAR(255) NOT NULL,
  price    NUMERIC(10,2) NOT NULL
);

CREATE INDEX idx_cart_user ON cart_items(user_id);

# --- !Downs
DROP TABLE cart_items;