# M1 离线验收样本

这里的作品、素材和通用文件均为合成输入。测试使用本地响应，表中的作品 ID 只用于区分任务。

## 通用 Storage

| 步骤 | 提交清单中的路径 | 文件来源 |
| --- | --- | --- |
| 首次提交 | `nested/a&b.txt`、`raw.bin` | `storage/nested/a&b.txt`、`storage/raw.bin` |
| 第二次提交 | `nested/a&b.txt` | `storage/nested/replacement.txt` |

第一次提交以空引用为预期头。第二次用首次回执的提交 ID 为预期头，替换文本并省略二进制文件。按首次提交读取两个文件时逐字节相同。按第二次提交读取 `raw.bin` 时返回 `404 FILE_NOT_FOUND`。推进引用后重放首次操作，返回同一旧回执。另用相同的旧预期头提交新操作，期待 `409 REF_CONFLICT`。

## Scratch 采集

`project-a.json` 和 `project-b.json` 都引用 `4e93aeb2c90fa41236c48d267cd5d4c5.svg`。只有 B 引用 `06a600e3d8e11ec87866a9ef6ed58479.svg`，缺件和补件场景对这个文件模拟 404 或 503。本地模拟服务按素材文件名提供原字节。需要缩略图时返回固定的有效图像，单独模拟缩略图成功或失败。

| 场景 | 本地响应 | 验收结果 |
| --- | --- | --- |
| 首采和跨项目复用 | 先让 ID 1001 完成 `project-a.json` 的采集和发布，再用相同源码字节采集 ID 1002 | 两项均 `complete`。第二个作品有 1 次元数据、1 次原件、0 次素材上游请求。各自首次发布一条提交 |
| 上游 `modified` 未变化 | 再采 ID 1001，继续返回与已发布版本 `currentVersion.upstreamModifiedAt` 相同的 `modified`，对象均可用 | 仅 1 次元数据请求，沿用原提交 |
| 上游确认缺件 | ID 1001 的上游 `modified` 变化，原件返回 `project-b.json`，新增素材在主源和备用源按重试预算始终返回 404 | `partial`，发布只含原件和可用素材的快照，记录新增素材的缺件原因 |
| 素材暂态失败后补件 | 新 ID 1003 返回 `project-b.json`；新增素材持续 503。下一轮保持相同且非空的 `modified`，素材恢复为 200 | 首轮 `failed`，保存源码引用，当轮不发布版本。下轮 0 次原件下载，补件后发布完整版本并删除匹配记录 |
| 素材字节错误 | 请求 B 的新增素材时返回另一份 SVG 的字节 | MD5 不匹配，该响应不能登记为可复用对象 |
| 缩略图暂态失败 | 源码和素材可用，所需缩略图持续 503 | `failed/THUMBNAIL_UNAVAILABLE`，单独检查已发布版本的 `currentVersion.upstreamModifiedAt` 和独立的文件完整性 |
| 迟到观察与回退 | 用 SB2、A、B 分别作为 X、A、B 三种源码；依次提交 X、B、A，观察时间为 X、A、B。随后再按更晚的观察时间提交 A | 查询 A 和 B 之间的时点得到 A，补录时当前版本仍为 B；随后回退到 A，复用 A 的源码对象 |
| Scratch 2 ZIP | 返回 `project.sb2`，其中包含 `project.json` 和 `0.svg` | 快照按 `project.sb2` 读取原始 ZIP，内嵌 SVG 随原件保留 |
| Scratch 1.4 | 使用下方固定的上游测试文件作为本地响应 | 原件识别为 Scratch 1.4，按 `project.sb` 归档并逐字节读回 |

### Scratch 1.4 独立样本

Scratch Foundation 的 Scratch VM 在提交 `b3266a0cfe5122f20b72ccd738a3dd4dff4fc5a5` 提供 `test/fixtures/single_sound.sb`。下载到临时目录后核对 SHA-256 `f62decd2cda580f453d2f99782e32fc08c058a90ed58d5ab640f86e353a74e82`，再作为本地响应输入。该文件通过上游仓库分发。这里的 SB2 和 JSON 样本随仓库提供。[Scratch 1.4 原件](https://github.com/scratchfoundation/scratch-vm/blob/b3266a0cfe5122f20b72ccd738a3dd4dff4fc5a5/test/fixtures/single_sound.sb)
