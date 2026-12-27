def fit(target: float) -> float:
    import trackio

    trackio.init(project="forge-demo", name="fit", auto_log_cpu=False, auto_log_gpu=False)
    weight = 0.0
    try:
        for step in range(1, 4):
            weight += 0.5 * (target - weight)
            trackio.log({"loss": (target - weight) ** 2}, step=step)
    finally:
        trackio.finish()
    return weight
