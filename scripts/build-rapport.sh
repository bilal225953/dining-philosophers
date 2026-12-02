#!/usr/bin/env bash
# Produit docs/rapport.pdf à partir de docs/rapport.md, avec Docker (images arm64 et amd64) :
#   1. minlag/mermaid-cli convertit chaque bloc ```mermaid en image PNG (docs/figures/fig-N.png) ;
#   2. pandoc/typst assemble le PDF (moteur Typst, sans LaTeX).
# Usage : ./scripts/build-rapport.sh
set -euo pipefail
cd "$(dirname "$0")/../docs"

mkdir -p figures
rm -f figures/*.mmd figures/*.png
echo '{"executablePath": "/usr/bin/chromium-browser", "args": ["--no-sandbox"]}' > figures/puppeteer.json

# extrait les blocs mermaid dans figures/fig-N.mmd et écrit rapport-pdf.md où ils sont remplacés par des images
python3 -I - <<'PY'
import re
src = open("rapport.md", encoding="utf-8").read()
count = 0
WIDTHS = [100, 80, 85, 80, 55, 70]   # largeur de chaque figure, en % de la page
def extract(match):
    global count
    count += 1
    open(f"figures/fig-{count}.mmd", "w", encoding="utf-8").write(match.group(1))
    return f"![](figures/fig-{count}.png){{width={WIDTHS[count-1]}%}}"
out = re.sub(r"```mermaid\n(.*?)```", extract, src, flags=re.S)
out = out.replace("\\newpage", "```{=typst}\n#pagebreak()\n```")
open("rapport-pdf.md", "w", encoding="utf-8").write(out)
print(count, "diagrammes")
PY

for mmd in figures/fig-*.mmd; do
    png="${mmd%.mmd}.png"
    docker run --rm -v "$PWD/figures:/data" minlag/mermaid-cli \
        -i "/data/$(basename "$mmd")" -o "/data/$(basename "$png")" -p /data/puppeteer.json -b white -s 2 > /dev/null
    echo "$png"
done

docker run --rm -v "$PWD:/data" -w /data pandoc/typst rapport-pdf.md -o rapport.pdf \
    --pdf-engine=typst --resource-path=. \
    --include-in-header=rapport-style.typ \
    -V papersize=a4 -V margin.x=1.9cm -V margin.y=2cm -V fontsize=10pt -V section-numbering=
rm -f rapport-pdf.md figures/*.mmd figures/puppeteer.json
echo "docs/rapport.pdf"
