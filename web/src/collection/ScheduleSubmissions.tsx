import { useState } from "react";
import { useInfiniteQuery, useQuery, useQueryClient } from "@tanstack/react-query";
import { Button } from "../components/ui/button";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../components/ui/table";
import { ApiError } from "../projects/api";
import { listScheduleSubmissions, type Submission, type SubmissionStatus } from "./api";
import { StatusError, StatusLink, Time } from "./reportPresentation";

const labels = { submitting: "提交中", accepted: "已受理", failed: "提交失败", unknown: "待确认" };
const queryRoot = ["schedule-submissions"];

export function ScheduleSubmissions({ navigate }: { navigate: (href: string) => void }) {
  const [token, setToken] = useState("");
  const [session, setSession] = useState(0);
  const client = useQueryClient();

  function setCredentials(next: string) {
    client.removeQueries({ queryKey: queryRoot });
    setSession(value => value + 1);
    setToken(next);
  }

  return <section aria-labelledby="schedule-submissions-heading">
    <h2 id="schedule-submissions-heading">调度提交</h2>
    {token ? <SubmissionReports key={session} token={token} session={session} navigate={navigate}
      clearCredentials={() => setCredentials("")} /> :
      <form className="schedule-controls" onSubmit={event => {
        event.preventDefault();
        const input = event.currentTarget.elements.namedItem("adminToken");
        if (input instanceof HTMLInputElement && input.value.trim()) {
          setCredentials(input.value.trim());
          input.value = "";
        }
      }}>
        <label>管理令牌 <input name="adminToken" type="password" autoComplete="off" required /></label>
        <Button type="submit" variant="outline" size="sm">查看调度提交</Button>
      </form>}
  </section>;
}

function SubmissionReports({ token, session, navigate, clearCredentials }: {
  token: string;
  session: number;
  navigate: (href: string) => void;
  clearCredentials: () => void;
}) {
  const [expanded, setExpanded] = useState(false);
  const [status, setStatus] = useState<SubmissionStatus | "">("");
  const client = useQueryClient();
  const latestKey = [...queryRoot, session, "latest"];
  const historyKey = [...queryRoot, session, "history", status];
  const latest = useQuery({
    queryKey: latestKey,
    queryFn: ({ signal }) => listScheduleSubmissions(token, 1, "", null, signal),
  });
  const history = useInfiniteQuery({
    queryKey: historyKey,
    enabled: expanded && latest.isSuccess,
    initialPageParam: null as string | null,
    queryFn: ({ pageParam, signal }) => listScheduleSubmissions(token, 15, status, pageParam, signal),
    getNextPageParam: page => page.nextMarker,
  });
  const items = history.data?.pages.flatMap(page => page.items) ?? [];
  const newest = latest.data?.items[0];
  const resetHistory = () => void client.resetQueries({ queryKey: historyKey, exact: true });
  const authError = [latest.error, expanded ? history.error : null].find(error =>
    error instanceof ApiError && (error.status === 401 || error.status === 403));

  if (authError instanceof ApiError) return <>
    <p className="banner collection-error" role="alert">{authError.status === 401 ? "管理令牌无效，请重新输入。" : "权限不足。"}</p>
    <Button type="button" variant="outline" size="sm" onClick={clearCredentials}>重新输入令牌</Button>
  </>;

  return <>
    <div className="schedule-controls">
      <Button variant="outline" size="sm" disabled={latest.isFetching || history.isFetching} onClick={() => {
        void latest.refetch();
        if (expanded) resetHistory();
      }}>刷新调度</Button>
      <Button variant="outline" size="sm" onClick={clearCredentials}>清除令牌</Button>
    </div>
    {latest.error ? <StatusError error={latest.error} retry={() => void latest.refetch()} />
      : latest.isPending ? <p role="status">正在读取调度提交…</p>
      : newest ? <SubmissionTable name="最新调度提交" items={[newest]} navigate={navigate} />
      : <p className="empty-note">暂无调度提交</p>}
    {newest && !latest.error && <Button variant="outline" size="sm" className="collection-more"
      aria-expanded={expanded} aria-controls="schedule-history" onClick={() => {
        if (!expanded) resetHistory();
        setExpanded(!expanded);
      }}>{expanded ? "收起提交历史" : "展开提交历史"}</Button>}
    <div id="schedule-history" hidden={!expanded || Boolean(latest.error)}>
      {expanded && <>
        <div className="schedule-controls">
          <label>提交状态 <select value={status} onChange={event => {
            const selected = event.target.value;
            client.removeQueries({ queryKey: [...queryRoot, session, "history", selected], exact: true });
            setStatus(selected === "submitting" || selected === "accepted" || selected === "failed" || selected === "unknown" ? selected : "");
          }}>
            <option value="">全部</option>
            {Object.entries(labels).map(([value, label]) => <option key={value} value={value}>{label}</option>)}
          </select></label>
        </div>
        {history.isPending && <p role="status">正在读取提交历史…</p>}
        {items.length > 0 && (!history.error || history.isFetchNextPageError) &&
          <SubmissionTable name="调度提交历史" items={items} navigate={navigate} />}
        {history.isSuccess && items.length === 0 && <p className="empty-note">暂无匹配的提交记录</p>}
        {history.error ? <StatusError error={history.error} retry={
          history.error instanceof ApiError && history.error.code === "INVALID_MARKER" ? resetHistory
            : () => void (history.isFetchNextPageError ? history.fetchNextPage() : history.refetch())
        } /> : history.hasNextPage && <Button variant="outline" size="sm" className="collection-more"
          disabled={history.isFetching} onClick={() => void history.fetchNextPage()}>
          {history.isFetchingNextPage ? "正在加载…" : "加载更多提交"}
        </Button>}
      </>}
    </div>
  </>;
}

function SubmissionTable({ name, items, navigate }: {
  name: string;
  items: Submission[];
  navigate: (href: string) => void;
}) {
  return <Table aria-label={name}>
    <TableHeader><TableRow>
      <TableHead scope="col">请求 ID</TableHead>
      <TableHead scope="col">状态</TableHead>
      <TableHead scope="col">发起时间</TableHead>
      <TableHead scope="col">更新时间</TableHead>
      <TableHead scope="col">尝试次数</TableHead>
      <TableHead scope="col">错误码</TableHead>
      <TableHead scope="col">采集轮次</TableHead>
    </TableRow></TableHeader>
    <TableBody>{items.map(item => <TableRow key={item.clientRequestId}>
      <TableCell><code>{item.clientRequestId}</code></TableCell>
      <TableCell>{labels[item.status]}</TableCell>
      <TableCell><Time value={item.startedAt} /></TableCell>
      <TableCell><Time value={item.updatedAt} /></TableCell>
      <TableCell>{item.attemptCount}</TableCell>
      <TableCell><code>{item.errorCode ?? "—"}</code></TableCell>
      <TableCell>{item.runId ?
        <StatusLink href={`/collection-status/runs/${item.runId}`} navigate={navigate}><code>{item.runId}</code></StatusLink> : "—"}</TableCell>
    </TableRow>)}</TableBody>
  </Table>;
}
