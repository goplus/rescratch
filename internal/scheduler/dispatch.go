package scheduler

import api "github.com/goplus/rescratch/api/scheduler"

type Delivery struct {
	Target   api.Target      // 原节点和会话
	Dispatch api.Dispatch    // 派发内容
	State    api.Disposition // 受理结果
}
