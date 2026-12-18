# MovieClaw 插件仓库 (`zaiwuli/movieclaw-plugins`)

参考 MovieClaw 官方插件仓库规范组织的个人插件源码与自动发版仓库。每个插件独立存放于 `plugins/<id>/`，通过 tag 独立打包并发布 `.mcplugin` Release。

## 目录结构

```
├── README.md
├── index.json                      插件目录索引（schema 2）
├── plugins/                        正式插件源码，每个目录对应一个插件 id
│   └── <id>/
│       ├── movieclaw-plugin.toml   插件清单（id / title / version / runtime / permissions）
│       ├── store.json              商店元数据（author / summary / category / icon）
│       ├── icon.svg                插件图标（可选）
│       ├── README.md               插件说明
│       ├── CHANGELOG.md            每版一节「## v<版本>」或「## <版本>」
│       └── <entry>/                插件代码与前端资源
├── scripts/
│   ├── pack.py                     固定时间戳确定性打包，输出 .mcplugin 与 sha256
│   ├── check_tag.py                校验 <id>-v<版本> tag 与清单、CHANGELOG 一致性
│   └── release_notes.py            截取对应版本的 CHANGELOG 作为 Release 正文
└── .github/workflows/
    ├── ci.yml                      PR / push 自动校验清单、store.json、打包与单测
    └── release.yml                 推送 <id>-v<版本> tag 自动打包并发布 GitHub Release
```

## 插件列表

| 插件 ID | 名称 | 当前版本 | 分类 | 说明 |
| --- | --- | --- | --- | --- |
| [`wecom-bot`](plugins/wecom-bot/) | 企业微信交互直推 | `2.3.7` | `messaging` | 企业微信自建应用直推，支持入库、播放、上传文件名和中文模板。 |
| [`cd2-115-sub`](plugins/cd2-115-sub/) | 115 云盘追更订阅 (CD2) | `0.2.0` | `tools` | 基于 CloudDrive2 Token 的 115 影视追更订阅（原生分库、防串片、待确认收件箱与可选洗版）。 |
| [`mc-metatube-library`](plugins/mc-metatube-library/) | MetaTube 影音刮削墙 | `0.1.13` | `library` | 统一对接原生 video 库的 MetaTube 并发刮削与私密海报墙插件。 |

## 本地打包与发版

### 1. 本地确定性打包

```bash
python3 scripts/pack.py plugins/<id> --output dist/<id>-<version>.mcplugin
```

### 2. 自动发版（GitHub Actions）

1. 更新 `plugins/<id>/movieclaw-plugin.toml` 中的 `version`，并在 `plugins/<id>/CHANGELOG.md` 顶部补充对应版本小节（如 `## v0.1.14 (2026-12-18)`）。
2. 提交并推送到 `main`。
3. 打上与清单版本一致的 tag 并推送（tag 格式固定为 `<id>-v<version>`）：

```bash
git tag <id>-v<version>
git push origin <id>-v<version>
```

GitHub Actions 会自动校验 tag、清单与 `CHANGELOG.md`，确定性打包 `<id>-<version>.mcplugin` 及 `.sha256`，并创建带 `--latest=false` 的独立 Release。
