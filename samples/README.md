# M1 作品清单

[Issue #4](https://github.com/goplus/rescratch/issues/4) 使用固定的 1,000 个公开作品做单机验收。本目录提供可解析的 2024 年小样本、生成工具的用法和难例来源。

| 文件 | 用途 |
|---|---|
| `m1-pilot-2024.jsonl` 和 `m1-pilot-2024.jsonl.sha256` | 实测入选的两条公开作品，可用于验证清单读取 |
| `m1-hard-candidates.jsonl` | 已核对原件格式或素材数量的候选，正式筛选仍须确认公开 |
| `m1-hard-case-leads.jsonl` | 待核对的旧格式和缺件线索，附来源及验证方法 |
| `m1-1000.jsonl` 和 `m1-1000.jsonl.sha256` | 正式筛选完成后生成的团队输入 |

清单每行一个 JSON 对象。采集端读取 `project_id`。其余字段用于溯源。`seq` 是清单顺序，`group` 是随机样本或难例，`year` 是 UTC 创建年份，`checked_at` 是本轮首次确认公开的时间。随机样本额外记录随机序号，难例记录标签和依据。文件使用 UTF-8 和 LF，SHA-256 对文件原始字节计算。

## 评审时复跑

在仓库根目录使用 Python 3.11 或以上版本。

```powershell
python -B scripts/verify_sample_manifest.py
```

此命令全程离线。在模拟上游检查六个年代各 160 条、40 条难例、去重、404 和年份过滤、预算中断后续跑、冻结保护和 SHA-256，同时校验仓库内真实小样本。2024 年小样本实测查询 6 个候选，其中 2 个入选。

## 正式筛选

1. 上游基线评审后，使用评审给出的请求间隔、暂停阈值和请求预算。六段 ID 区间按现有设计，每段取 160 个。它们是年份内的抽样窗口。若实测通过率过低，在冻结前确认是否调整对应区间。
2. 按实际原件复核难例，把合格线索追加到 `m1-hard-candidates.jsonl`。Scratch 1.4 查二进制格式，Scratch 2 查文件结构，资源多查不同素材名数量，缺件查作品实际引用和主备 CDN 的复查证据。生成器需要覆盖四类的至少 40 个不同候选，最终每类至少入选 1 个。各类固定配额待评审确认。
3. 在 PowerShell 中将下面三个变量设为已评审的数值，然后执行。预算到达后保留 SQLite 检查点，下次以同一工作目录续跑。

```powershell
python -B scripts/sample_manifest.py full --hard-cases samples/m1-hard-candidates.jsonl --interval $approvedIntervalSec --slow-ms $approvedPauseMs --max-requests $approvedRequestBudget
```

提交前核对正式文件恰好 1,000 行、ID 唯一、六个年代各 160 条、难例 40 条，并验证摘要。将清单和摘要一起提交，团队后续首采和复查使用同一份文件。
