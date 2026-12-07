// Package archive 是作品版本管理的内核。
//
// 本包只依赖标准库，禁止 import database/sql、net/http、
// github.com/lib/pq 以及本仓库的 api/* 包。所有 I/O 由适配器
// （internal/archive/postgres、internal/archive/blob、
// internal/archive/http）实现，内核只描述规则。
package archive
