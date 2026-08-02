#!/usr/bin/env sysbench
-- Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

-- Symmetric preparation-only adapter for the fixed Table Group Sysbench schema.
-- Row values use the pinned oltp_common.lua generators; only the DDL shape and
-- bounded multi-row flush size differ from upstream preparation.

require("oltp_common")

local load_batch_rows = 1000

local function connect()
   local driver = sysbench.sql.driver()
   return driver:connect()
end

local function require_single_thread(command)
   assert(sysbench.opt.threads == 1,
          command .. " requires exactly one Sysbench thread")
end

local function route_table(connection, table_num)
   worker_table_num = table_num
   configure_worker_route(connection)
end

local function create_table(connection, table_num)
   connection:query(string.format([[
CREATE TABLE IF NOT EXISTS sbtest%d (
  id INT NOT NULL,
  k INT NOT NULL,
  c CHAR(120) NOT NULL,
  pad CHAR(60) NOT NULL,
  PRIMARY KEY (id),
  INDEX k_%d (k)
)]], table_num, table_num))
end

local function insert_batch(connection, table_num, rows)
   connection:query(string.format(
      "INSERT INTO sbtest%d (id, k, c, pad) VALUES %s",
      table_num, table.concat(rows, ",")))
end

local function load_table(connection, table_num)
   route_table(connection, table_num)
   print(string.format("Inserting %d records into 'sbtest%d'",
                       sysbench.opt.table_size, table_num))

   local rows = {}
   for id = 1, sysbench.opt.table_size do
      rows[#rows + 1] = string.format(
         "(%d,%d,'%s','%s')",
         id,
         sb_rand(1, sysbench.opt.table_size),
         get_c_value(),
         get_pad_value())
      if #rows == load_batch_rows then
         insert_batch(connection, table_num, rows)
         rows = {}
      end
   end
   if #rows > 0 then
      insert_batch(connection, table_num, rows)
   end
end

local function create_database()
   require_single_thread("create_database")
   local connection = connect()
   route_table(connection, 1)
   connection:query("CREATE DATABASE sbtest")
   connection:disconnect()
end

local function prepare_ddl()
   require_single_thread("prepare_ddl")
   local connection = connect()
   route_table(connection, 1)
   for table_num = 1, sysbench.opt.tables do
      print(string.format("Creating table 'sbtest%d'...", table_num))
      create_table(connection, table_num)
   end
   connection:disconnect()
end

local function prepare_data()
   local connection = connect()
   for table_num = sysbench.tid % sysbench.opt.threads + 1,
                    sysbench.opt.tables,
                    sysbench.opt.threads do
      load_table(connection, table_num)
   end
   connection:disconnect()
end

sysbench.cmdline.commands.create_database = {create_database}
sysbench.cmdline.commands.prepare_ddl = {prepare_ddl}
sysbench.cmdline.commands.prepare_data = {
   prepare_data,
   sysbench.cmdline.PARALLEL_COMMAND
}

function event()
   error("prepare.lua exposes preparation commands only")
end
