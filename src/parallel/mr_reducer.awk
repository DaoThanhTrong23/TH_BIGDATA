BEGIN { FS="\t"; OFS="\t" }
{
    lbl = $1
    cnt[lbl] += $2
    s_ecg[lbl] += $3
    s_eda[lbl] += $4
    s_resp[lbl] += $5
}
END {
    for (k in cnt) {
        printf "%s\t%d\t%.6f\t%.6f\t%.6f\n", k, cnt[k], s_ecg[k]/cnt[k], s_eda[k]/cnt[k], s_resp[k]/cnt[k]
    }
}
