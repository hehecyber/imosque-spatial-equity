"""Assemble notebooks/run_colab.ipynb from src/*.py (Colab runner)."""
import json, glob, os
def md(s): return {"cell_type":"markdown","metadata":{},"source":s}
def code(s): return {"cell_type":"code","metadata":{},"execution_count":None,"outputs":[],"source":s}
cells=[md("# iMosque 2.0 Spatial Equity (Kelompok 4) - Colab runner\nRuns the whole pipeline: ingest -> lakehouse -> catchment graph + 2SFCA/FOI -> MCDA + MCLP site selection -> validation -> benchmark -> figures."),
 code("!apt-get -qq install -y osmium-tool openjdk-17-jdk-headless > /dev/null\n!pip -q install pyspark==3.5.1 'h3>=4.1' graphframes==0.6 folium scipy rasterio 'pulp==2.9.0' geopandas scikit-learn\n!java -version 2>&1 | head -1\nimport os; [os.makedirs(f'/content/imosque/{d}', exist_ok=True) for d in ('src','out')]; os.chdir('/content/imosque')")]
for f in sorted(glob.glob("src/*.py")):
    cells.append(code(f"%%writefile {f}\n"+open(f).read()))
steps=["01_ingest","02_lakehouse","03_graph_access","04_site_selection","05_validation","06_benchmark","07_figures_map"]
for s in steps:
    cells.append(code(f"!cd /content/imosque && python -u src/{s}.py 2>&1 | grep -v WARN | tee out/{s}.log | tail -60"))
cells.append(code("!cd /content/imosque && zip -qr /content/imosque_out.zip out && ls -la /content/imosque_out.zip && du -sh data/*"))
nb={"cells":cells,"metadata":{"kernelspec":{"name":"python3","display_name":"Python 3"},"colab":{"provenance":[]}},"nbformat":4,"nbformat_minor":5}
os.makedirs("notebooks",exist_ok=True)
json.dump(nb,open("notebooks/run_colab.ipynb","w"),indent=1)
print("cells",len(cells))
