# Paper reproducibility Makefile.
#
# Runs from the project root as:
#   make -C paper <target>
#
# Targets:
#   fixture          redacted SQL fixture in paper/fixtures/YYYY-MM-DD/
#   schema-snapshot  DDL + migrations + config at paper/schema/YYYY-MM-DD/
#   figures          fig2, fig3 → paper/outputs/*
#   tables           table1 (IAA), table3 (ablation), table4 (sentiment) → paper/outputs/*
#   all              schema-snapshot + fixture + figures + tables
#   clean            wipe paper/outputs/ (keeps .gitkeep)

ROOT := $(abspath $(dir $(lastword $(MAKEFILE_LIST)))/..)
PY   ?= python3
DATE := $(shell date -u +%Y-%m-%d)
OUT  := $(ROOT)/paper/outputs

.PHONY: all fixture schema-snapshot figures tables clean help

help:
	@echo "Paper reproducibility targets:"
	@echo "  fixture          generate paper/fixtures/$(DATE)/fixture.sql.gz"
	@echo "  schema-snapshot  capture paper/schema/$(DATE)/*"
	@echo "  figures          build fig2, fig3 in paper/outputs/"
	@echo "  tables           build table1, table3, table4 in paper/outputs/"
	@echo "  all              schema-snapshot + fixture + figures + tables"
	@echo "  clean            wipe paper/outputs/"

fixture:
	cd $(ROOT) && $(PY) scripts/make_paper_fixture.py

schema-snapshot:
	cd $(ROOT) && scripts/snapshot_schema.sh $(DATE)

$(OUT)/fig2_signal_distribution.png: $(ROOT)/paper/notebooks/plot_signal_distribution.py
	cd $(ROOT) && $(PY) paper/notebooks/plot_signal_distribution.py

$(OUT)/fig3_risk_tiers.png: $(ROOT)/paper/notebooks/plot_risk_tiers.py
	cd $(ROOT) && $(PY) paper/notebooks/plot_risk_tiers.py

$(OUT)/table1_iaa.tex: $(ROOT)/paper/notebooks/compute_iaa.py
	cd $(ROOT) && $(PY) paper/notebooks/compute_iaa.py

$(OUT)/table3_ablation.tex: $(ROOT)/paper/notebooks/ablation_signals.py
	cd $(ROOT) && $(PY) paper/notebooks/ablation_signals.py

$(OUT)/table4_sentiment_agreement.tex: $(ROOT)/paper/notebooks/sentiment_agreement.py
	cd $(ROOT) && $(PY) paper/notebooks/sentiment_agreement.py

figures: $(OUT)/fig2_signal_distribution.png $(OUT)/fig3_risk_tiers.png

tables: $(OUT)/table1_iaa.tex $(OUT)/table3_ablation.tex $(OUT)/table4_sentiment_agreement.tex

all: schema-snapshot fixture figures tables

clean:
	find $(OUT) -type f ! -name '.gitkeep' -delete
