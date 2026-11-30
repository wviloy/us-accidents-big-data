"""Create reproducible PNG figures from the small aggregated outputs."""
import csv,json,os
from pathlib import Path
ROOT=Path(os.environ.get("PROJECT_ROOT",Path(__file__).resolve().parents[1])).resolve()
mpl_config=ROOT/"outputs/.mplconfig"
mpl_config.mkdir(parents=True,exist_ok=True)
os.environ.setdefault("MPLCONFIGDIR",str(mpl_config))
cache_dir=ROOT/"outputs/.cache"
cache_dir.mkdir(parents=True,exist_ok=True)
os.environ.setdefault("XDG_CACHE_HOME",str(cache_dir))
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

OUT=ROOT/"outputs/charts"; MET=ROOT/"outputs/metrics"; GOLD=ROOT/"data/analytics"
OUT.mkdir(parents=True,exist_ok=True)
COLORS=["#2463a6","#e58a2b","#3b9877","#c54f52"]
plt.rcParams.update({"figure.dpi":140,"axes.spines.top":False,"axes.spines.right":False,"font.size":9})

def csv_rows(name):
 with (GOLD/f"{name}.csv").open(encoding="utf-8",newline="") as f:return list(csv.DictReader(f))

def main():
 # H1: normalized severity mix in the largest weather classes.
 h=json.loads((MET/"hypotheses.json").read_text(encoding="utf-8"))
 h1=h["h1_weather_severity"]; wx={}
 for r in h1["weather_counts_by_severity"]:wx.setdefault(r["weather_group"],{})[str(r["severity"])]=int(r["count"])
 names=sorted(wx,key=lambda x:-sum(wx[x].values()))[:15]; levels=sorted({k for x in wx.values() for k in x})
 fig,ax=plt.subplots(figsize=(10,5)); bottom=np.zeros(len(names))
 for i,lv in enumerate(levels):
  vals=np.array([wx[n].get(lv,0) for n in names],dtype=float); den=np.array([sum(wx[n].values()) for n in names]); vals=100*vals/den
  ax.bar(names,vals,bottom=bottom,label=f"Severity {lv}",color=COLORS[i%len(COLORS)]);bottom+=vals
 group_sizes=[sum(wx[n].values()) for n in names]
 for i,n in enumerate(names):ax.text(i,101,f"n={group_sizes[i]:,}".replace(","," "),ha="center",va="bottom",fontsize=7,rotation=90)
 h1_note=f"χ²({h1['degrees_freedom']})={h1['chi2']:,.0f}; p={h1['p_value_display']}; Cramer's V={h1['cramers_v']:.3f}. Редкие категории объединены в Other."
 ax.set_ylim(0,128);ax.set_ylabel("Доля происшествий, %");ax.set_title("Severity по погодным группам (группировка как в тесте H1)",pad=28);ax.tick_params(axis="x",rotation=55);ax.legend(ncol=4,loc="upper center",bbox_to_anchor=(.5,-.30));fig.text(.5,.015,h1_note,ha="center",fontsize=8);fig.tight_layout(rect=(0,.06,1,1));fig.savefig(OUT/"h1_weather_severity.png",bbox_inches="tight");plt.close(fig)
 # H2: mean and median duration by visibility band.
 rows=csv_rows("mart_visibility_duration"); order=["<1 mi","1–<5 mi","5–<10 mi","10+ mi","Unknown"]; by={r["visibility_band"]:r for r in rows}; labels=[x for x in order if x in by]
 fig,ax=plt.subplots(figsize=(7,4));x=np.arange(len(labels));means=[float(by[a]["mean_duration_min"]) for a in labels];med=[float(by[a]["median_duration_min"]) for a in labels]
 ax.bar(x-.18,means,.36,label="Средняя",color=COLORS[0]);ax.bar(x+.18,med,.36,label="Медиана",color=COLORS[1]);ax.set_xticks(x,labels);ax.set_ylabel("Минуты");ax.set_title("Продолжительность по видимости (валидные интервалы до 7 суток)");ax.legend();fig.tight_layout();fig.savefig(OUT/"h2_visibility_duration.png");plt.close(fig)
 # H3: weekday × hour heatmap.
 t=csv_rows("mart_accidents_time"); matrix=np.zeros((7,24));names_day={int(r["weekday_num"]):r["weekday"] for r in t}
 for r in t:matrix[int(r["weekday_num"])-1,int(r["event_hour"])]=int(r["accident_count"])
 order_idx=[2,3,4,5,6,7,1];matrix=matrix[[i-1 for i in order_idx]];days=[names_day.get(i,str(i)) for i in order_idx]
 fig,ax=plt.subplots(figsize=(10,4.5));im=ax.imshow(matrix,aspect="auto",cmap="YlOrRd");ax.set_yticks(range(7),days);ax.set_xticks(range(24));ax.set_xlabel("Час начала");ax.set_title("Число зарегистрированных ДТП по дню недели и часу");fig.colorbar(im,ax=ax,label="Число ДТП");fig.tight_layout();fig.savefig(OUT/"h3_weekday_hour.png");plt.close(fig)
 # ML standardized centers heatmap.
 ml=json.loads((MET/"ml_metrics.json").read_text(encoding="utf-8"));centers=np.array(ml["centers_standardized"])
 fig,ax=plt.subplots(figsize=(7,3.5));im=ax.imshow(centers,aspect="auto",cmap="coolwarm",vmin=-2,vmax=2);ax.set_yticks(range(len(centers)),[f"Кластер {i}" for i in range(len(centers))]);ax.set_xticks(range(6),["Широта","Долгота","Час","Видимость","Температура","Влажность"],rotation=25,ha="right");ax.set_title(f"Центры KMeans; silhouette={ml['silhouette_euclidean']:.3f}");fig.colorbar(im,ax=ax,label="Стандартизированное значение");fig.tight_layout();fig.savefig(OUT/"ml_cluster_centers.png");plt.close(fig)
 print("Charts written:",", ".join(p.name for p in sorted(OUT.glob("*.png"))))

if __name__=="__main__":main()
