package web

import syncapi "github.com/goplus/rescratch/api/sync"

type CollectionControlEventResponse = syncapi.CollectionControlEventResponse
type CollectionRunSummaryResponse = syncapi.CollectionRunSummaryResponse
type ListCollectionRunsResponse = syncapi.ReportPage[CollectionRunSummaryResponse]

// Web 对外展示已知回执字段，Sync 的私有报告保留存入数据库时的 JSON。
type CollectionRunItemResponse = syncapi.CollectionRunItemResponse
type ListCollectionRunResultsResponse = syncapi.ReportPage[CollectionRunItemResponse]

type RunRequestStatsItemResponse = syncapi.RunRequestStatsItemResponse
type GetRunRequestStatsResponse = syncapi.RequestStatsReport[[]RunRequestStatsItemResponse]
