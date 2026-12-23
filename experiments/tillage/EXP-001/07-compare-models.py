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

    line(748, "EXP-001    /    SCYM corn tillage    /    Run 03", 21)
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
            634 - i * 17,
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
        540,
        "Training includes fitted field intercepts. Test predictions use zero field effects.",
        10,
    )
    line(523, "AIC and BIC use the full-sample maximum likelihood fits.", 10)
    from scipy.stats import f, t

    fit = read("fits/M4-0.json")
    keys = C["models"]["M4"]
    cov = np.array(fit["lag_covariance"])
    pd.DataFrame(cov, index=keys, columns=keys).to_csv("results/lag_covariance.csv")
    coef = b.query("model=='M4'").set_index("term").loc[keys, "estimate"].to_numpy()
    df = fit["counties"] - 1

    def contrast(weights):
        estimate = weights @ coef
        se = np.sqrt(weights @ cov @ weights)
        half = t.ppf(0.975, df) * se
        return {
            "estimate": estimate,
            "se": se,
            "lower": estimate - half,
            "upper": estimate + half,
        }

    contrasts = pd.DataFrame(
        {
            "prior_five": contrast(np.eye(len(keys))[1:6].sum(axis=0)),
            "current_and_prior_five": contrast(np.eye(len(keys))[:6].sum(axis=0)),
        }
    ).T
    contrasts.to_csv("results/contrasts.csv")
    # Four adjacent differences span the equal-lag null. Exclude current X.
    R = np.diff(np.eye(len(keys))[1:6], axis=0)
    diff = R @ coef
    stat = float(diff @ np.linalg.solve(R @ cov @ R.T, diff) / 4)
    prob = float(f.sf(stat, 4, df))
    line(490, "M4   /   Low versus high tillage by calendar year", 15)
    line(469, "Adjusted associations in bu/ac with county-clustered 95% intervals", 10)

    def interval(r):
        return f"{r.estimate:+.3f}     [{r.lower:+.3f}, {r.upper:+.3f}]"

    for i, key in enumerate(keys[:6]):
        r = b[(b.model == "M4") & (b.term == key)].iloc[0]
        line(442 - 22 * i, "Current year" if i == 0 else f"T - {i}")
        pdf.setStrokeColorRGB(0.12, 0.37, 0.5)
        y = 446 - 22 * i
        pdf.drawString(358, y - 4, interval(r))
        scale = 120 / max(
            1,
            b[b.model.eq("M4") & b.term.isin(keys[:6])][["lower", "upper"]]
            .abs()
            .max()
            .max(),
        )
        pdf.setLineWidth(0.6)
        pdf.line(218, y - 9, 218, y + 9)
        pdf.setLineWidth(1.7)
        pdf.line(218 + r.lower * scale, y, 218 + r.upper * scale, y)
        pdf.circle(218 + r.estimate * scale, y, 2.7, fill=1)
    line(301, "Five prior years combined     " + interval(contrasts.iloc[0]))
    line(280, "Current plus five prior years     " + interval(contrasts.iloc[1]))
    line(
        249,
        f"Equal prior coefficients    |    Wald F(4, {df}) = {stat:.3f}     p = {prob:.4g}",
        12,
    )
    delta = summary.loc["M4", "RMSE_test"] - summary.loc["M2", "RMSE_test"]
    line(220, f"M4 minus M2 test RMSE    {delta:+.4f} bu/ac. Negative favors M4.", 11)
    line(
        188,
        "All models include July VPD, soil productivity, annual RCI, state-year and field effects.",
        10,
    )
    line(
        171,
        "M4 separates unknown years at each lag and counts older missing years separately.",
        10,
    )
    line(
        154,
        "History begins in 2005. At least three classified prior years are required across all history.",
        10,
    )
    line(
        137,
        "These associations mix within-field and between-field differences. Causality is unresolved.",
        10,
    )
    line(
        100,
        f"Validation warnings by task    {len(warnings)}   /   See page 2 for details.",
        10,
    )
    pdf.showPage()
    line(744, "Run 03    /    Validation notes", 18)
    line(
        718,
        "Counts cover all rows in each task. A single field-year can recur across training folds.",
        10,
    )
    line(
        694,
        f"Lag diagnostics    |    Maximum absolute r = {warns[0]['max_abs_r']:.3f}     Maximum indicator VIF = {warns[0]['max_lag_vif']:.2f}",
        11,
    )
    y = 663
    for w in warnings:
        if y < 40:
            pdf.showPage()
            y = 740
        line(y, w, 10)
        y -= 16
    pdf.save()
    return {
        "warnings": warnings,
        "lag_equality_F": stat,
        "df1": 4,
        "df2": df,
        "p_value": prob,
        "M4_minus_M2_RMSE": float(delta),
    }


start()
gate("comparison", compare)
