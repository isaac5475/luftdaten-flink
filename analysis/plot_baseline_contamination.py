"""Evidence figure: Q1's "baseline" latency is post-burst drain, not steady state."""
import numpy as np, matplotlib
matplotlib.use("Agg"); matplotlib.rcParams["pdf.fonttype"]=42; matplotlib.rcParams["ps.fonttype"]=42
import matplotlib.pyplot as plt
INK_MUTED="#52514e"; GRID="#d8d7d2"; BAND="#f2dcd2"; S1="#2a78d6"; S2="#eb6834"

since=np.load('/tmp/q1_since.npy'); lat=np.load('/tmp/q1_lat.npy')
fig,(ax1,ax2)=plt.subplots(2,1,figsize=(418.25368/72.27,4.2),
                           gridspec_kw={"height_ratios":[1,1],"hspace":0.95})
fig.patch.set_facecolor("white")

# --- percentiles of baseline-labelled latency vs time since burst end --------
edges=np.arange(0,181,10); xs=[]; p50=[]; p95=[]
for a,b in zip(edges[:-1],edges[1:]):
    m=(since>=a)&(since<b)
    if m.sum()<500: continue
    xs.append((a+b)/2); p50.append(np.percentile(lat[m],50)); p95.append(np.percentile(lat[m],95))
far=since>=180
ax1.axvspan(0,30,color=BAND,zorder=0,label="first 30 s after burst end")
ax1.plot(xs,p95,color=S2,marker="s",markersize=3.5,linewidth=1.4,markeredgewidth=0,label="p95")
ax1.plot(xs,p50,color=S1,marker="o",markersize=3.5,linewidth=1.4,markeredgewidth=0,label="p50")
ax1.axhline(np.percentile(lat[far],95),color=S2,linestyle=":",linewidth=1.1)
ax1.axhline(np.percentile(lat[far],50),color=S1,linestyle=":",linewidth=1.1)
ax1.set_yscale("log"); ax1.set_xlim(0,180)
ax1.set_xlabel("seconds since the preceding burst ended",color=INK_MUTED,fontsize=8)
ax1.set_ylabel("latency (ms)",color=INK_MUTED,fontsize=8)
ax1.legend(fontsize=6.5,frameon=False,labelcolor=INK_MUTED,loc="upper right",ncol=3)
ax1.set_title("Q1 samples labelled \"baseline\" by sink time",color="#0b0b0b",fontsize=8.5,loc="left",pad=4)

# --- what the label change does to the reported number ----------------------
q=["Q1","Q2","Q3","Q4","Q5"]
sink =[20853,105,15694,328,326]   # old: labelled by sink time
prod =[ 3100,106,  588,327,325]   # fixed: labelled by production time
stead=[  103,103,  296,324,323]   # production time, recovery window excluded
x=np.arange(len(q)); w=0.27
ax2.bar(x-w,sink ,w,color=S2,label="sink time (old)")
ax2.bar(x  ,prod ,w,color=S1,label="production time (fixed)")
ax2.bar(x+w,stead,w,color="#1baf7a",label="production time, recovery excl.")
ax2.set_yscale("log"); ax2.set_xticks(x); ax2.set_xticklabels(q)
ax2.set_ylabel("baseline p95 (ms)",color=INK_MUTED,fontsize=8)
ax2.set_ylim(top=10**5.2)
ax2.legend(fontsize=6.5,frameon=False,labelcolor=INK_MUTED,loc="upper center",
           bbox_to_anchor=(0.5,1.24),ncol=3)
for xi,a,b in zip(x,sink,prod):
    if a/b>2: ax2.annotate(f"{a/b:.0f}x",(xi-w,a),textcoords="offset points",xytext=(0,3),
                           ha="center",fontsize=6.5,color=INK_MUTED)
ax2.set_title("Effect on the reported baseline p95",color="#0b0b0b",fontsize=8.5,loc="left",pad=4)

for ax in (ax1,ax2):
    ax.grid(True,color=GRID,linewidth=0.5,alpha=0.9); ax.set_axisbelow(True)
    for sp in ("top","right"): ax.spines[sp].set_visible(False)
    for sp in ("left","bottom"): ax.spines[sp].set_color(GRID)
    ax.tick_params(colors=INK_MUTED,labelsize=7)
fig.savefig("plots/baseline_contamination.png",dpi=300,bbox_inches="tight",facecolor="white")
fig.savefig("plots/baseline_contamination.pdf",bbox_inches="tight",facecolor="white")
print("wrote plots/baseline_contamination.{png,pdf}")
