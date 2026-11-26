# M1 固定作品样本

采集程序直接读取 TXT，每行一个作品 ID。现在可以用两条真实样本联调。正式的 1,000 条待基线确定、选样完成后冻结。[试样 TXT](../config/m1-pilot-2024.txt) · [TXT 的 SHA-256](../config/m1-pilot-2024.sha256) · [入样记录](m1-pilot-2024.jsonl)

正式运行读取 `config/m1-project-ids.txt` 和 `config/m1-project-ids.sha256`。每轮将 TXT 的实际摘要写入 `collection_runs.config_sha256`。GitHub Actions 在本分支负责 PR 的离线校验。[PR #10 的运行约定](https://github.com/goplus/rescratch/blob/a4ea5b406876c5dae43e10c54b0a522faef429c9/docs/M1模型设计.md#L19-L34) · [验收要求 #4](https://github.com/goplus/rescratch/issues/4)

在仓库根目录运行下面一条命令（Python 3.11+），可同时核对试样的 TXT、摘要和选样记录，并打印实际分布。

```shell
python scripts/read_sample_manifest.py config/m1-pilot-2024.txt --evidence samples/m1-pilot-2024.jsonl
```

## 年代分布

正式清单计划从以下六段各随机选 160 个，合计 960 个。按 UTC 创建年份分组。每条入选记录都有作品 ID、创建时间和匿名确认公开的时间。

| 年份 | 候选 ID 区间（含两端） | 目标 | 当前小样本 |
|---|---|---:|---:|
| 2016 | 108453927–112865537 | 160 | 0 |
| 2018 | 199609402–250424761 | 160 | 0 |
| 2020 | 382035329–415155070 | 160 | 0 |
| 2022 | 635180234–778801136 | 160 | 0 |
| 2024 | 961105214–1016537984 | 160 | 2 |
| 2026 | 1378390044–1442982255 | 160 | 0 |

## 难例分布

另选 40 个难例，与随机样本按作品 ID 去重。以下是选样目标和现有证据。正式筛选时还要逐个确认公开状态。[候选及证据](m1-hard-candidates.jsonl) · [待核线索](m1-hard-case-leads.jsonl)

| 类型 | 目标 | 已掌握的候选证据 |
|---|---:|---|
| Scratch 1.x 二进制 | 4 | 4 个有原件文件头记录，例如 `569176` 为 `ScratchV02`。具体 1.4 覆盖仍待确认。 |
| Scratch 2 | 12 | 3 个已识别为 SB2 JSON，例如 `112865537`。另有 39 个待核线索。 |
| 资源特别多 | 20 | 10 个归档作品各有至少 100 个不同素材文件名。例如 `971198126` 有 450 处引用，使用 347 个文件名。 |
| 资源缺失 | 4 | 已确认 0 个。13 条历史线索待核对具体引用、主站重试和备用 CDN 响应。 |

<details>
<summary>复现与验证</summary>

- 每个年代用年份作随机种子，在区间内无放回抽 ID。匿名元数据返回 200、作品 ID 匹配、公开标志一致、创建年份吻合时入选。2024 年小样本实际检查 6 个候选，2 个入选、4 个返回 404。
- 本地归档核对了上述 10 个多素材作品的项目文件 SHA-256 和全部引用文件的 MD5，按作品去重后共 1,605 份文件。8 份 Windows 检出文件有换行转换，按 Git 保存的原始字节校验通过。
- `python scripts/verify_sample_manifest.py` 离线测试真实小样本和模拟 1,000 条的生成、分布、去重、续跑及校验。正式文件加入仓库后，CI 也会读取它和摘要并校验实际分布。
- 基线取团队评审值。筛选入口为 `python scripts/sample_manifest.py full --help`。选样记录保留在 `samples/m1-1000.jsonl` 供审阅，采集端直接使用 TXT。

</details>
