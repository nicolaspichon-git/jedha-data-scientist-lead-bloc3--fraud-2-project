---
version: v20
locale: en
project: automatic fraud detection
description: simplified data infrastructure diagram with data flows, control flows and dependencies
---

```mermaid
flowchart TD
	subgraph G1_CHK["(3c) Ingestion Monitoring : Controls + Ops Alerting"]
		G1_T2(["⏱ every 5 minutes"])
		G1_ING_CHK{{"<b>dag_watch : check</b><br/>exploitation controls :<br/>freshness, empty run, rejection rate, volume invariant, backlog, disk usage"}}
		G1_OPS["<b>ops channel</b><br/>(ops @ <i>Discord webhook</i>)"]
		G1_DMS["<b>dead man's switch</b><br/>(<i>healthchecks.io</i>)"]
	end    
	    
	subgraph DL[" "]
		subgraph DL_SILVER["Silver"]
			DL_TXN[("<b>transactions</b>")]
		end		
		DL_RUNS("<b>pipeline_runs</b><br/>(read, valid, rejected)")
	end
	
	OPS("<b>ops_state</b><br/>(state of the controls)")
	EXTERNALS["managed watchers"]
	
    %% ---
    
    %% ---------- Control flow ----------
	G1_T2 ==> G1_ING_CHK
	
    %% ---------- Data flow ----------
    DL_RUNS -->|"last runs"| G1_ING_CHK
    DL_TXN  -->|"last rows"| G1_ING_CHK
    OPS  -->|"previous state"| G1_ING_CHK
    G1_ING_CHK -->|"state of controls, on change"| OPS
    G1_ING_CHK  -->|"pipeline alert"| G1_OPS
    G1_ING_CHK  -->|"ping"| G1_DMS
    G1_DMS  -->|"when ping is missing"| G1_OPS
    
    EXTERNALS -->|"servers alerts"| G1_OPS
    
    %% ---------- Group colours (pale wash) ----------
    style G1_CHK fill:#fdf8dc,stroke:#e6c000,stroke-width:2px
    style DL   fill:#fafaf9,stroke:#b9b9b2,stroke-width:2px
    style DL_SILVER  fill:#eef0f2,stroke:#78808a,stroke-width:2px

    %% ---------- Nodes : same hue, more intense ----------
    classDef nWATCH fill:#fbeea0,stroke:#e6c000,stroke-width:1.5px,color:#111111
    class G1_T2,G1_ING_CHK,G1_OPS,G1_DMS,EXTERNALS nWATCH
    %% simulation scaffolding : dashed border, absent from a real deployment
    classDef demo fill:#ffffff,stroke:#8a6a3c,stroke-width:1.5px,stroke-dasharray:4 3,color:#333333
    class DLY demo

    %% ---------- Shared stores : white, overriding the group colour ----------
    %% written and/or read by more than one pipeline
    classDef shared fill:#ffffff,stroke:#2b2b2b,stroke-width:2.5px,color:#111111
    class DL_TXN,DL_RUNS,OPS shared

```