package service

import (
	"database/sql"
	"time"
)

// Config 是 Executor 服务自己的运行参数，不依赖 YAML 配置 DTO。
type Config struct {
	Executor     *ExecutorNode
	Server       Server
	Archive      Archive
	Auth         Auth
	Scratch      Scratch
	Collection   Collection
	OpenDatabase func() (*sql.DB, error)
}

type ExecutorNode struct {
	ID            string
	RxBytesPerSec int64
	TxBytesPerSec int64
}

type Server struct {
	Listen string
}

type Archive struct {
	URL               string
	PublisherTokenEnv string
}

type Auth struct {
	ScheduleTokenEnv string
	ReaderTokenEnv   string
}

type Scratch struct {
	FixtureURL string
}

type Collection struct {
	Workers              int
	MetadataWorkers      int
	AssetWorkers         int
	AssetCheckWorkers    int
	AssetUploadWorkers   int
	DirectUploadMinBytes int64
	AssetBufferBytes     int64
	RequestsPerSecond    float64
	ProjectTimeBudget    time.Duration
}
