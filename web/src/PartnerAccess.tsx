import { useState, type FormEvent } from "react";
import { useQuery } from "@tanstack/react-query";
import { Check, Copy, Eye, EyeOff, KeyRound, Plus, Server, RefreshCw, Globe } from "lucide-react";
import { Button } from "./components/ui/button";
import { Input } from "./components/ui/input";
import "./partner-access.css";

export type Auth = { appId: string; recoveryKey: string };
type TokenInfo = { tokenId: string; expiresAt: string; revokedAt?: string };
type Issued = TokenInfo & { token: string };
type Details = { name: string; repositories: string[]; tokens: TokenInfo[]; usedBytes: number; repoLimit: number; byteLimit: number };
const localPreview = /^(?:localhost\.?|127\..*|0\.0\.0\.0|\[::1\])$/.test(window.location.hostname);
const apps = "/internal/v1/partner/apps";

async function request<T>(method: string, auth?: Auth, suffix = "", name?: string): Promise<T> {
  const path = auth ? `${apps}/${encodeURIComponent(auth.appId)}${suffix}` : apps;
  const response = await fetch(path, {
    method, credentials: "omit", redirect: "error", cache: "no-store",
    headers: auth ? { Authorization: `Bearer ${auth.recoveryKey}` } : { "Content-Type": "application/json" },
    body: name === undefined ? undefined : JSON.stringify({ name }),
  });
  if (!response.ok) {
    const messages: Record<number, string> = {
      400: "请检查应用名称或凭据格式。", 401: "应用 ID 或恢复密钥不正确，或应用已停用。",
      404: "服务未开放自助接入，或该资源已不存在。", 429: "已达到额度上限，请稍后重试或检查用量。",
    };
    throw new Error(messages[response.status] || "服务暂时不可用，请稍后重试。");
  }
  if (response.status === 204) return undefined as T;
  if (!response.headers.get("Content-Type")?.includes("application/json")) throw new Error("服务未开放自助接入。");
  return response.json();
}

function Field({ label, value, secret = true }: { label: string; value: string; secret?: boolean }) {
  const [show, setShow] = useState(!secret);
  const [copied, setCopied] = useState(false);
  const [failed, setFailed] = useState(false);
  async function copy() {
    try {
      await navigator.clipboard.writeText(value);
      setCopied(true);
      setFailed(false);
      window.setTimeout(() => setCopied(false), 1800);
    } catch { setFailed(true); }
  }
  return <div className="app-field">
    <strong>{label}</strong>
    <div className="partner-secret">
      <Input aria-label={label} readOnly autoComplete="off" type={show ? "text" : "password"} value={value} onFocus={e => e.target.select()} />
      {secret && <Button variant="outline" aria-label={`显示或隐藏 ${label}`} onClick={() => setShow(!show)}>{show ? <EyeOff /> : <Eye />}</Button>}
      <Button variant="outline" aria-label={`复制 ${label}`} onClick={copy}>{copied ? <Check /> : <Copy />}{copied ? "已复制" : "复制"}</Button>
    </div>
    {failed && <p role="alert">无法访问剪贴板，请手动复制。</p>}
  </div>;
}

export function PartnerAccess({ session, onSession }: { session?: Auth; onSession: (auth?: Auth) => void }) {
  const [manage, setManage] = useState(false);
  const [auth, setAuth] = useState<Auth | undefined>(session);
  const [details, setDetails] = useState<Details>();
  const [issued, setIssued] = useState<Issued>();
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  function clear() {
    onSession(); setAuth(undefined); setDetails(undefined); setIssued(undefined); setError(""); setManage(false);
  }
  const restored = useQuery({
    queryKey: ["managed-app", session?.appId], gcTime: 0,
    enabled: !!session && !details,
    queryFn: () => request<Details>("GET", session),
  });
  const current = details ?? restored.data;
  async function run(action: () => Promise<void>) {
    if (pending) return;
    setError(""); setPending(true);
    try { await action(); }
    catch (e) { setError(e instanceof Error && !(e instanceof TypeError) ? e.message : "网络请求失败，请检查连接并刷新用量确认结果。"); }
    finally { setPending(false); }
  }
  async function load(identity: Auth) {
    const data = await request<Details>("GET", identity);
    setDetails(data); setAuth(identity); onSession(identity); setIssued(undefined);
  }
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const data = new FormData(event.currentTarget);
    const field = (key: string) => String(data.get(key)).trim();
    void run(async () => {
      if (manage) {
        const appId = field("appId");
        if (!/^app_[a-f0-9-]{36}$/.test(appId)) throw new Error("请填写创建时保存的完整应用 ID。");
        await load({ appId, recoveryKey: field("key") });
      } else {
        const result = await request<Auth & Issued>("POST", undefined, "", field("name"));
        setAuth({ appId: result.appId, recoveryKey: result.recoveryKey }); setIssued(result);
      }
    });
  }
  return <div className="partner-access">
    <h1>开发者中心</h1>
    <p>为网站创建独立的应用身份，使用 Rescratch CLI 管理作品和版本。</p>
    {!window.isSecureContext ? <p role="alert">请使用 HTTPS 或本机回环地址打开此页面。</p> : !auth ? <section>
      <div className="app-switch">{[false, true].map(mode => <Button key={String(mode)} variant={manage === mode ? "default" : "ghost"} aria-pressed={manage === mode} disabled={pending} onClick={() => { setManage(mode); setError(""); }}>{mode ? <KeyRound /> : <Plus />}{mode ? "管理已有应用" : "创建应用"}</Button>)}</div>
      <form key={String(manage)} onSubmit={submit} autoComplete="off">
        {manage ? <>
          <label htmlFor="appId">应用 ID</label><Input id="appId" name="appId" placeholder="app_…" required maxLength={64} />
          <label htmlFor="key">恢复密钥</label><Input id="key" type="password" name="key" autoComplete="off" required maxLength={64} placeholder="创建应用时保存的 Recovery Key" />
          <p>可查看仓库与用量、生成新 Token 或撤销旧 Token。恢复密钥丢失后无法找回。</p>
        </> : <>
          <label htmlFor="name">应用名称</label><Input id="name" name="name" required maxLength={80} placeholder="例如，我的编程课堂" />
          <div className="app-notice"><Globe size={18} /><div><strong>仓库默认公开</strong><br />其他应用可读取公开主线的文件和历史版本。开启公开浏览后，访客也能下载。只有你的应用能推送到自己的仓库。</div></div>
          <p>无需注册或审批。每个应用最多 100 个仓库、1 GiB 存储。恢复密钥仅显示一次，请自行保管，丢失后无法找回。</p>
        </>}
        <Button type="submit" disabled={pending}>{pending ? "处理中…" : manage ? "进入管理中心" : "创建并生成 Token"}</Button>
      </form>
    </section> : issued ? <section>
      <h2><KeyRound size={19} />{current ? "新 Token 已生成" : "应用已创建"}</h2>
      <p>关闭或刷新后无法再次查看密钥。请将恢复密钥与网站后端的 Access Token 分开保存。</p>
      <Field label="应用 ID" value={auth.appId} secret={false} />
      {!current && <Field label="恢复密钥" value={auth.recoveryKey} />}
      <Field label="Access Token" value={issued.token} />
      <p>编号 {issued.tokenId} · 有效至 {new Date(issued.expiresAt).toLocaleString("zh-CN")}</p>
      <Button disabled={pending} onClick={() => run(() => load(auth))}>已保存，进入管理中心</Button>
    </section> : restored.isError && !current ? <p role="alert">应用信息加载失败，请退出后重新进入。</p> : !current ? <p>正在加载应用…</p> : <>
      <section>
        <div className="app-row"><h2>{current.name}</h2><Button variant="outline" disabled={pending} onClick={() => run(() => load(auth))}><RefreshCw />刷新用量</Button></div>
        <p>{auth.appId}</p>
        <strong>仓库 {current.repositories.length} / {current.repoLimit} · 存储 {current.usedBytes.toLocaleString()} 字节 / {current.byteLimit / 2 ** 30} GiB</strong>
        <progress aria-label="存储用量" value={current.usedBytes} max={current.byteLimit} />
        <details><summary>我的仓库</summary>{current.repositories.length ? current.repositories.map(repo => <p key={repo}><a href={`/repositories/${encodeURIComponent(repo)}`}><code>{repo}</code> →</a></p>) : <p>尚未创建仓库。</p>}</details>
      </section>
      <section>
        <div className="app-row"><h2>Access Token</h2><Button disabled={pending} onClick={() => run(async () => setIssued(await request<Issued>("POST", auth, "/tokens")))}><Plus />生成新 Token</Button></div>
        <p>每枚 Token 有效期为 30 天。更新网站配置并验证后，再撤销旧 Token。</p>
        {current.tokens.map(t => {
          const status = t.revokedAt ? "已撤销" : Date.parse(t.expiresAt) <= Date.now() ? "已过期" : "有效";
          return <div className="app-row app-token" key={t.tokenId}><div><code>{t.tokenId}</code><br />{status} · {new Date(t.expiresAt).toLocaleString("zh-CN")} 到期</div>
            {status === "有效" && <Button variant="outline" disabled={pending} onClick={() => {
              if (window.confirm(`撤销 ${t.tokenId} 后，使用它的网站将立即失去访问权限。确认撤销？`)) void run(async () => {
                await request<void>("DELETE", auth, `/tokens/${t.tokenId}`); await load(auth);
              });
            }}>撤销</Button>}</div>;
        })}
      </section>
    </>}
    {error && <p role="alert">{error}</p>}
    {session && <p>在此标签页内切换页面会保留管理状态。刷新、关闭或退出后需重新验证。</p>}
    {auth && <Button variant="ghost" disabled={pending} onClick={clear}>退出并清除页面凭据</Button>}
    <section>
      <h2><Server size={19} />配置网站后端</h2>
      <p>在运行 CLI 的后端设置环境变量。请勿将密钥放入前端代码或提交到仓库。</p>
      {localPreview && <p>请填写网站后端可访问的 Rescratch 服务根地址（含协议和端口）。在同一台电脑测试时，可使用当前页面地址去掉 /partners。</p>}
      <pre>RESCRATCH_GIT_URL={localPreview ? "<Rescratch 服务地址>" : window.location.origin}{"\n"}RESCRATCH_PARTNER_TOKEN=&lt;Access Token&gt;</pre>
      <p>加载配置后，在空目录中使用一个未被占用的仓库名。</p>
      <pre>rescratch repo create my-game{"\n"}rescratch init --repo my-game</pre>
    </section>
  </div>;
}
