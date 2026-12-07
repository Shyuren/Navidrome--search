# 作品名、俗称与热梗的代表曲规则

这是面向大众音乐搜索的初始清单，不是完整原声目录或实时热榜。每条规则只沿作品/俗称到核心歌名方向展开，不把歌名反向连到作品或其他规则。简繁、全拼、首字母由查询层生成，不持久化进主索引。

每个作品最多配置 32 首；本地索引确认的曲目通过调用者凭据按 ID 回源，每个目标优先一个版本，共用并发及总超时。宽泛搜索仍受 `MAX_QUERY_VARIANTS` 限制。表中的“条目数”包含显式俗称，不重复计入自动生成的简繁/拼音形式。核心标题可命中不同版本；短标题附带歌手约束。歌曲先按标题相关性排序，带 Live、Remix、Piano 等版本标记的同曲结果降权。

运行时数据源：[app/work_aliases.json](../app/work_aliases.json)。自定义格式与热重载说明：[README](../README.md#外部别名与热加载)。

| 分类 | 触发词条目 | 目标关联数 |
|---|---:|---:|
| 动漫 / ACG | 86 | 236 |
| 影视 / 剧集 | 25 | 41 |
| 游戏 / 热梗 | 21 | 31 |
| 合计 | 132 | 308 |

补充条目参考官方音乐目录：[紫罗兰永恒花园](https://tv.violet-evergarden.jp/music/)、[葬送的芙莉莲](https://frieren-anime.jp/music/1st_1/)、[孤独摇滚](https://bocchi.rocks/kessokuband/discography/?article_id=kessoku_live_kousei)、[轻音少女](https://www.tbs.co.jp/anime/k-on/k-on_tv/disc/cd_1.html)、[凉宫春日](https://www.haruhi.tv/fanclub/goods_cd.html)、[高达 SEED](https://gundam-official.com/seed/news/item.php?category_id=&id=21244&offset=76)、[植物大战僵尸作曲家原声目录](https://laurashigihara.bandcamp.com/album/plants-vs-zombies-soundtrack)。保留常用核心标题，避免依赖完整版本后缀。

## 动漫 / ACG

| 作品 / 俗称 | 代表曲核心标题 |
|---|---|
| 未闻花名 | secret base / 青い栞 |
| 我们仍未知道那天所看见的花的名字 | secret base / 青い栞 |
| 你的名字 | 前前前世 / スパークル / なんでもないや |
| 灌篮高手 | 世界が終るまでは / 君が好きだと叫びたい |
| 数码宝贝 | Butter-Fly / brave heart |
| 某科学的超电磁炮 | only my railgun |
| 超电磁炮 | only my railgun |
| 罪恶王冠 | Euterpe / My Dearest / βίος |
| 新世纪福音战士 | 残酷な天使のテーゼ |
| EVA | 残酷な天使のテーゼ |
| 进击的巨人 | 紅蓮の弓矢 / Call of Silence / 悪魔の子 |
| 鬼灭之刃 | 紅蓮華 / 炎 |
| 咒术回战 | 廻廻奇譚 / 青のすみか |
| 铃芽之旅 | すずめ |
| 我推的孩子 | アイドル |
| 火影忍者 | ブルーバード / ホタルノヒカリ |
| 海贼王 | ウィーアー |
| 航海王 | ウィーアー |
| 名侦探柯南 | 名探偵コナン メイン / Secret of my heart / 渡月橋 |
| 刀剑神域 | crossing field |
| 四月是你的谎言 | 光るなら |
| 头文字D | Deja Vu / Running in the 90s / Rage Your Dream |
| 千与千寻 | いつも何度でも / あの夏へ |
| 天空之城 | 君をのせて |
| 哈尔的移动城堡 | 人生のメリーゴーランド |
| 龙猫 | となりのトトロ |
| 秒速五厘米 | One more time, One more chance |
| 紫罗兰永恒花园 | Sincerely / みちしるべ |
| 葬送的芙莉莲 | 勇者 / 晴る / Anytime Anywhere |
| 孤独摇滚 | 青春コンプレックス / 星座になれたら / ギターと孤独と蒼い惑星 |
| 间谍过家家 | ミックスナッツ / 喜劇 |
| 轻音少女 | ふわふわ時間 / 天使にふれたよ / U&I |
| 凉宫春日 | God knows / ハレ晴レユカイ |
| 凉宫春日的忧郁 | God knows / ハレ晴レユカイ |
| 机动战士高达 | DAYBREAK'S BELL（L'Arc～en～Ciel） / RE:I AM（Aimer） / INVOKE（T.M.Revolution） / JUST COMMUNICATION（TWO-MIX） / 閃光（Alexandros） / 祝福（YOASOBI） / RAISE YOUR FLAG（MAN WITH A MISSION） / BEYOND THE TIME（TM NETWORK） |
| 高达00 | DAYBREAK'S BELL（L'Arc～en～Ciel） / 罠（THE BACK HORN） / Ash Like Snow（the brilliant green） / フレンズ（Stephanie） / LOVE TODAY（Taja） / 儚くも永久のカナシ（UVERworld） / Prototype（石川智晶） / 泪のムコウ（ステレオポニー） / trust you（伊藤由奈） / Unlimited Sky（川濑智子） / TOMORROW（恒松步） / 閉ざされた世界（THE BACK HORN） / クオリア（UVERworld） / もう何も怖くない、怖くはない（石川智晶） / CHANGE（UVERworld） |
| 高达独角兽 | RE:I AM（Aimer） / StarRingChild（Aimer） / 流星のナミダ（栗山千明） / B-Bird（earthmind） / BROKEN MIRROR（BOOM BOOM SATELLITES） / Everlasting（Kylee） / Merry-Go-Round（化学超男子） |
| 高达SEED | INVOKE（T.M.Revolution） / あんなに一緒だったのに（See-Saw） / Realize（玉置成実） / Believe（玉置成実） / moment（Vivian or Kazuma） / FIND THE WAY（中岛美嘉） / RIVER（石井竜也） |
| 高达W | JUST COMMUNICATION（TWO-MIX） / RHYTHM EMOTION（TWO-MIX） / LAST IMPRESSION（TWO-MIX） |
| 闪光的哈萨维 | 閃光（Alexandros） / Möbius（mpi） |
| 水星的魔女 | 祝福（YOASOBI） / slash（yama） / 君よ 気高くあれ（シユイ） |
| 铁血的奥尔芬斯 | RAISE YOUR FLAG（MAN WITH A MISSION） / Survivor（BLUE ENCOUNT） / フリージア（Uru） |
| 逆袭的夏亚 | BEYOND THE TIME（TM NETWORK） |
| 钢之炼金术师 | again / ホログラム / 嘘 |
| 夏目友人帐 | 一斉の声 / 夏夕空 |
| 犬夜叉 | Dearest / Every Heart / 時代を越える想い |
| CLANNAD | だんご大家族 / 時を刻む唄 |
| 魔法少女小圆 | コネクト / Magia |

## 影视 / 剧集

| 作品 / 俗称 | 代表曲核心标题 |
|---|---|
| 大话西游 | 一生所爱 |
| 泰坦尼克号 | My Heart Will Go On |
| 速度与激情 | See You Again |
| 爱乐之城 | City of Stars |
| 寻梦环游记 | Remember Me |
| 冰雪奇缘 | Let It Go |
| 这个杀手不太冷 | Shape of My Heart |
| 星际穿越 | Cornfield Chase |
| 盗梦空间 | Time |
| 加勒比海盗 | He's a Pirate |
| 哈利波特 | Hedwig's Theme |
| 重庆森林 | 梦中人 / California Dreaming |
| 不能说的秘密 | 不能说的秘密 |
| 仙剑奇侠传 | 杀破狼 / 一直很安静 / 逍遥叹 |
| 仙剑奇侠传三 | 偏爱 / 生生世世爱 / 此生不换 |
| 仙剑三 | 偏爱 / 生生世世爱 / 此生不换 |
| 甄嬛传 | 红颜劫 / 凤凰于飞 |
| 西游记 | 云宫迅音 / 敢问路在何方 |
| 鬼怪 | Stay With Me |
| 请回答1988 | 青春 / 不要担心 |
| 想见你 | Last Dance / 想见你想见你想见你 |
| 新白娘子传奇 | 千年等一回 / 渡情 |
| 射雕英雄传 | 铁血丹心 / 世间始终你好 / 一生有意义 |
| 笑傲江湖 | 沧海一声笑 / 笑红尘 |
| 琅琊榜 | 红颜旧 / 风起时 |

## 游戏 / 热梗

| 作品 / 俗称 | 代表曲核心标题 |
|---|---|
| 英雄联盟 | Legends Never Die / RISE / 孤勇者 |
| 英雄联盟双城之战 | Enemy / 孤勇者 |
| 双城之战 | Enemy / 孤勇者 |
| 黑神话悟空 | 云宫迅音 / 戒网 |
| 赛博朋克边缘行者 | I Really Want to Stay at Your House |
| 赛博朋克2077 | I Really Want to Stay at Your House / Never Fade Away |
| 尼尔机械纪元 | Weight of the World |
| 植物大战僵尸 | Zombies on Your Lawn / Grasswalk / Graze the Roof |
| 东方Project | Bad Apple |
| 东方计划 | Bad Apple |
| 传说之下 | MEGALOVANIA / Hopes and Dreams |
| 最终幻想十 | To Zanarkand / 素敵だね |
| 拔剑神曲 | βίος |
| 核爆神曲 | aLIEz |
| 处刑曲 | il vento d'oro |
| JOJO黄金之风 | il vento d'oro |
| 黑人抬棺 | Astronomia |
| 极乐净土 | 極楽浄土 |
| 恋爱循环 | 恋愛サーキュレーション |
| 千本樱 | 千本桜 |
| 打上花火 | 打上花火 |
