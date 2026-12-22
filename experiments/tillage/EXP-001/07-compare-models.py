import numpy as np
import pandas as pd
from reportlab.pdfgen.canvas import Canvas

from common import TASKS, C, db, gate, read, require, start


def compare():
    c = db()
    reports = {"model": [], "predictions": []}
    coef = []
    scores = []
    full = []
    for model, fold in TASKS:
        key = f"{model}-{fold}"
        for kind, rows in reports.items():
            result = read(f"validation/{kind}_{key}.json")
            require(result["status"] in ("PASS", "WARN"), key)
            rows.append(result)
        fit = read(f"fits/{key}.json")
        if fold == 0:
            coef.extend(dict(model=model, **b) for b in fit["coefficients"])
            full.append({"model": model, "AIC": fit["AIC"], "BIC": fit["BIC"]})
            continue
        scores.extend(
            c.execute(f"""select '{model}' as model,{fold} as fold,split,count(*) n,
              sum(abs(prediction-corn_yield_bu_ac)) sae,sum((prediction-corn_yield_bu_ac)^2) sse
              from 'predictions/{key}.parquet' group by split""").fetchall()
        )
    for name, rows in reports.items():
        pd.DataFrame(rows).to_csv(f"validation/{name}_validation.csv", index=False)
    scores = pd.DataFrame(scores, columns=["model", "fold", "split", "n", "sae", "sse"])
    require(len(scores) == len(C["models"]) * C["folds"] * 2, "Missing fold metrics")
    pooled = scores.groupby(["model", "split"], as_index=False)[
        ["n", "sae", "sse"]
    ].sum()
    require(
        (
            pooled.query("split=='test'").n
            == read("validation/input_validation.json")["rows"]
        ).all(),
        "Test coverage",
    )
    metrics = pd.concat([scores, pooled.assign(fold="overall")], ignore_index=True)
    metrics["RMSE"] = np.sqrt(metrics.sse / metrics.n)
    metrics["MAE"] = metrics.sae / metrics.n
    metrics.to_csv("results/metrics.csv", index=False)
    b = pd.DataFrame(coef)
    b.to_csv("results/coefficients.csv", index=False)
    summary = metrics.query("fold=='overall'").pivot(
        index="model", columns="split", values=["RMSE", "MAE"]
    )
    summary.columns = ["_".join(k) for k in summary.columns]
    summary = summary.join(pd.DataFrame(full).set_index("model"))
    for metric in ["RMSE_test", "MAE_test"]:
        summary[metric + "_vs_M0"] = summary[metric] - summary.loc["M0", metric]
    for metric in ["RMSE_test", "MAE_test"]:
        summary[metric + "_vs_M1"] = summary[metric] - summary.loc["M1", metric]
    summary.to_csv("results/model_comparison.csv")
    warns = (
        [read("validation/input_validation.json")]
        + reports["model"]
        + reports["predictions"]
    )
    warnings = [f"{z['stage']} | {w}" for z in warns for w in z.get("warnings", [])]
    pdf = Canvas("results/report.pdf", pagesize=(612, 792))

    def line(y, s, size=11):
        pdf.setFont("Helvetica", size)
        pdf.drawString(40, y, s)

    line(748, "EXP-001    /    SCYM corn tillage    /    Run 02", 21)
    line(
        714,
        f"{warns[0]['fields']:,} fields     {warns[0]['rows']:,} observations     {warns[0]['counties']} counties",
    )
    line(680, "Pooled field-level cross-validation   |   Errors in bu/ac", 14)

    def row(y, values):
        for x, value in zip([40, 93, 176, 257, 339, 414, 499], values):
            pdf.setFont("Helvetica", 9)
            pdf.drawString(x, y, str(value))

    row(
        653, ["Model", "Train RMSE", "Test RMSE", "Train MAE", "Test MAE", "AIC", "BIC"]
    )
    for i, (m, r) in enumerate(summary.iterrows()):
        row(
            630 - i * 19,
            [m]
            + [
                f"{r[k]:.3f}"
                for k in [
                    "RMSE_train",
                    "RMSE_test",
                    "MAE_train",
                    "MAE_test",
                    "AIC",
                    "BIC",
                ]
            ],
        )
    line(
        550,
        "Training includes fitted field intercepts. Test predictions use zero field effects.",
        10,
    )
    line(532, "AIC and BIC use the full-sample maximum likelihood fits.", 10)
    line(495, "Full-sample contrasts   |   County-clustered 95% intervals", 14)
    y = 465
    for r in b[b.term.isin(["X", "D", "H"])].itertuples():
        term = {
            "X": "Current low vs high",
            "D": "Per prior low year",
            "H": "Prior share, 0 to 100%",
        }[r.term]
        line(
            y,
            f"{r.model}   {term}     {r.estimate:+.3f}   [{r.lower:+.3f}, {r.upper:+.3f}] bu/ac",
        )
        y -= 17
    line(
        375,
        "All models adjust for July VPD, soil productivity, annual RCI, unknown prior years and state-year.",
        10,
    )
    line(
        355,
        "Associations only. History starts in 2005. At least three observed prior years are required.",
        10,
    )
    delta = summary.loc["M2", "RMSE_test"] - summary.loc["M1", "RMSE_test"]
    line(
        320,
        f"Adding duration changed test RMSE by {delta:+.4f} bu/ac relative to M1.",
        13,
    )
    share = summary.loc["M3", "RMSE_test"] - summary.loc["M2", "RMSE_test"]
    line(298, f"M3 minus M2 test RMSE is {share:+.4f} bu/ac. Negative favors M3.", 11)
    line(265, f"Validation warnings ({len(warnings)})", 13)
    y = 240
    for w in warnings:
        if y < 40:
            pdf.showPage()
            y = 740
        line(y, w, 10)
        y -= 16
    pdf.save()
    return {
        "warnings": warnings,
        "duration_rmse_delta": float(delta),
        "share_vs_count_rmse_delta": float(share),
    }


start()
gate("comparison", compare)
