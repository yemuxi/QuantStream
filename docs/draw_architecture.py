"""Generate both GitHub diagrams with Matplotlib. No network or data files needed."""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib import font_manager as fm
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch, Circle

OUT = Path(__file__).resolve().parent
INK, MUTED, WHITE = "#142e46", "#465e73", "#ffffff"
TEAL, BLUE, VIOLET, GOLD = "#00786c", "#235ac1", "#6946ad", "#9c5313"


def render(lang):
    zh = lang == "zh"
    def tr(en, cn):
        return cn if zh else en

    family = "DejaVu Sans"
    if zh:
        available = {f.name for f in fm.fontManager.ttflist}
        family = next((s for s in ("Microsoft YaHei", "PingFang SC", "Noto Sans CJK SC",
                                    "Source Han Sans SC", "SimHei") if s in available), None)
        if not family:
            raise SystemExit("Install Noto Sans CJK SC or use --lang en.")
    fig = plt.figure(figsize=(13.6, 7.6), dpi=100, facecolor="#f4f7fb")
    ax = fig.add_axes((0, 0, 1, 1), xlim=(0,1360), ylim=(760,0))
    ax.axis("off")

    def label(x,y,s,size=13,color=INK,bold=False,align="left"):
        ax.text(x,y,s,va="center",ha=align,fontsize=size,color=color,
                fontfamily=family,weight="bold" if bold else "normal")

    def rect(x,y,w,h,fill,edge="none",radius=12):
        ax.add_patch(FancyBboxPatch((x,y),w,h,boxstyle=f"round,pad=0,rounding_size={radius}",
                                     linewidth=1.15,facecolor=fill,edgecolor=edge))

    def arrow(x,y,u,v,color):
        ax.add_patch(FancyArrowPatch((x,y),(u,v),shrinkA=1,shrinkB=1,
                     arrowstyle="-|>",mutation_scale=15,linewidth=1.8,color=color))

    def node(x,y,w,title,detail,color):
        rect(x,y,w,87,WHITE,"#d5dfeb")
        rect(x+13,y+16,4,55,color,radius=2)
        label(x+29,y+29,title,14,color,True)
        label(x+29,y+60,detail,11.5,MUTED)

    label(40,45,"QuantStream",24,INK,True)
    label(332,46,tr("Trade processing architecture","成交处理架构"),18,MUTED)
    label(1320,46,"BTCUSDT   /   Python 3.11",13,MUTED,True,"right")
    for x,en,cn in [(40,"01   INPUT","01   数据源"),(332,"02   INGEST","02   行情接入"),
                    (646,"03   COMPUTE","03   增量计算"),(986,"04   OUTPUT","04   输出")]:
        label(x,107,tr(en,cn),12,MUTED,True)
    rows = [
        (140,TEAL,"WebSocket",tr("Live aggregate trades","在线聚合成交"),
         tr("Sequence by ID","按成交 ID 排序"),tr("Deduplicate + REST repair","去重与 REST 缺口回补"),
         tr("Closed bars","已关闭窗口"),tr("Console + raw JSONL archive","控制台输出与原始 JSONL 归档")),
        (267,BLUE,tr("Parquet · 7 days","Parquet · 七天"),tr("12,339,519 trades","12,339,519 条成交"),
         tr("Batch replay","分批回放"),tr("Duplicates + disorder","重复与乱序注入"),
         tr("Verified snapshot","已验证快照"),tr("Parquet + quality report","Parquet 与质量报告")),
        (394,VIOLET,tr("Parquet · 1 day","Parquet · 一天"),tr("731,065 trades","731,065 条成交"),
         "Kafka",tr("One symbol, one partition","单品种单分区"),
         "ClickHouse + Redis",tr("Versioned rows + latest values","版本化写入与最新值缓存"))]
    for y,color,a,b,c,d,e,f in rows:
        node(40,y,250,a,b,color)
        node(332,y,272,c,d,color)
        node(986,y,334,e,f,color)
        for left,right in [(290,332),(604,646),(944,986)]:
            arrow(left+2,y+43,right-3,y+43,color)

    rect(646,140,298,341,INK)
    label(795,177,tr("Shared stream engine","共享流式计算引擎"),16,WHITE,True,"center")
    for j,(en,cn) in enumerate([("2 s watermark","2 秒水位线"),("1 min + 5 min bars","1 分钟与 5 分钟 K 线"),
                                  ("OHLCV · VWAP","OHLCV · VWAP"),("20 streaming factors","20 项增量因子")]):
        y=232+j*49
        ax.add_patch(Circle((674,y),4,color="#65d9c8"))
        label(691,y,tr(en,cn),13,WHITE)
    ax.plot([666,924],[406,406],color="#496781",lw=1)
    label(795,444,tr("State snapshots","状态快照"),13,"#a4ede6",True,"center")
    arrow(795,484,795,519,GOLD)
    node(646,522,674,tr("SQLite recovery","SQLite 故障恢复"),
         tr("Local event journal or Kafka offsets + engine state","本地事件日志，或 Kafka 消费位置与引擎状态"),GOLD)
    node(40,522,564,tr("Independent Polars reference","独立 Polars 批量参考"),
         tr("Compare every window, factor and null position","逐窗口核对行情、因子及空值位置"),BLUE)
    label(40,505,tr("VALIDATION","一致性验证"),10,BLUE,True)
    label(989,505,tr("RECOVERY","故障恢复"),10,GOLD,True)
    rect(40,641,1280,82,"#e1ecff")
    label(67,682,tr("Verified snapshot","已验证快照"),14,BLUE,True)
    arrow(273,682,338,682,BLUE)
    label(366,682,"FastAPI",15,INK,True)
    arrow(481,682,550,682,BLUE)
    label(576,682,tr("Python SDK · Parquet export","Python SDK · Parquet 导出"),13,INK,True)
    label(929,682,"Prometheus  /  Grafana",13,INK,True)
    ax.plot([897,897],[661,703],lw=1,color="#a6bfdf")
    fig.savefig(OUT/f"architecture-{lang}.png",dpi=180,facecolor=fig.get_facecolor())
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lang",choices=["en","zh","both"],default="both")
    lang = parser.parse_args().lang
    for name in (("en","zh") if lang=="both" else (lang,)):
        render(name)


