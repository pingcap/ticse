-- Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
--
-- Matched MySQL/TiDB logical schema contract for the Web3 Q1/Q2/flex gate.
-- This file is an input contract. Current CSE support is admitted separately;
-- unsupported DDL or query behavior must fail instead of rewriting this schema.

CREATE DATABASE IF NOT EXISTS web3_test_01
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_bin;

USE web3_test_01;

CREATE TABLE web3_test_01 (
  platform_id INT NOT NULL,
  token_address VARCHAR(128) NOT NULL,
  wallet_address VARCHAR(128) NOT NULL,
  block_height BIGINT NULL,
  block_time BIGINT NULL,
  tag_dev TINYINT NULL,
  tag_insider TINYINT NULL,
  tag_kol TINYINT NULL,
  funding_source TEXT NULL,
  funding_time BIGINT NULL,
  last_active_time BIGINT NULL,
  db_create_time TIMESTAMP(6) NULL,
  db_modify_time TIMESTAMP(6) NULL,
  tag_sniper TINYINT NULL,
  tag_whale TINYINT NULL,
  tag_lp_contract TINYINT NULL,
  balance DECIMAL(65, 30) NULL,
  spot_open_time BIGINT NULL,
  spot_close_time BIGINT NULL,
  tag_hand TINYINT NULL,
  tag_suspected_insider TINYINT NULL,
  tag_initial_bundler TINYINT NULL,
  tag_bot TINYINT NULL,
  tag_fresh_wallet TINYINT NULL,
  tag_smart_money TINYINT NULL,
  spot_position DECIMAL(65, 30) NULL,
  buy_volume DECIMAL(65, 30) NULL,
  sell_volume DECIMAL(65, 30) NULL,
  buy_usd DECIMAL(65, 30) NULL,
  sell_usd DECIMAL(65, 30) NULL,
  buy_count BIGINT NULL,
  sell_count BIGINT NULL,
  avg_buy_price_usd DECIMAL(65, 30) NULL,
  avg_sell_price_usd DECIMAL(65, 30) NULL,
  realized_pnl DECIMAL(65, 30) NULL,
  actual_balance DECIMAL(65, 30) NULL,
  tag_dev_height BIGINT NULL,
  tag_sniper_height BIGINT NULL,
  tag_fresh_wallet_height BIGINT NULL,
  tag_hand_height BIGINT NULL,
  tag_initial_bundler_height BIGINT NULL,
  tag_lp_contract_height BIGINT NULL,
  tag_suspected_insider_height BIGINT NULL,
  tag_whale_height BIGINT NULL,
  tag_insider_height BIGINT NULL,
  tag_black_hole TINYINT NULL,
  tag_black_hole_height BIGINT NULL,
  act_sell_volume DECIMAL(65, 30) NULL,
  act_sell_usd DECIMAL(65, 30) NULL,
  tag_smart_contract TINYINT NULL,
  KEY idx_web3_q1_wallet_recent (
    platform_id,
    wallet_address,
    tag_black_hole,
    last_active_time DESC,
    balance
  ),
  KEY idx_web3_q2_token_balance (
    platform_id,
    token_address,
    tag_black_hole,
    tag_sniper,
    tag_lp_contract,
    balance DESC,
    tag_whale
  ),
  KEY idx_web3_flex_token_balance_recent (
    platform_id,
    token_address,
    tag_black_hole,
    tag_sniper,
    tag_lp_contract,
    balance DESC,
    last_active_time ASC,
    tag_whale
  )
);
