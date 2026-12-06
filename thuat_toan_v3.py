from collections import Counter


def get_outcome_label(item):
    loc = item.get("LocationIDWin")
    if loc == 2:
        return "Tài"
    if loc == 1:
        return "Xỉu"
    total = item.get("DiceSum", 0)
    return "Tài" if int(total) >= 11 else "Xỉu"


def _current_streak(outcomes):
    if not outcomes:
        return "Không có dữ liệu", 0
    last = outcomes[-1]
    count = 0
    for val in reversed(outcomes):
        if val == last:
            count += 1
        else:
            break
    return last, count


def _alternating_streak(outcomes):
    if len(outcomes) < 2:
        return 0
    streak = 1
    for i in range(len(outcomes) - 1, 0, -1):
        if outcomes[i] != outcomes[i - 1]:
            streak += 1
        else:
            break
    return streak if streak >= 2 else 0


def predict_next_session(sessions):
    if not sessions:
        return {
            "du_doan": "Tài",
            "xac_suat_tai": 50.0,
            "xac_suat_xiu": 50.0,
            "do_tin_cay": 0.0,
            "phuong_phap": "mac_dinh_can_bang",
            "ly_do": "Chưa có dữ liệu phiên lịch sử, trả về cân bằng mặc định.",
            "mau_cau": "Chưa có cầu",
            "so_phien_phan_tich": 0,
        }

    ordered = sorted(sessions, key=lambda x: int(x.get("GameSessionID", 0)))
    recent = ordered[-100:]
    outcomes = [get_outcome_label(item) for item in recent]
    sums = [int(item.get("DiceSum", 0)) for item in recent]

    tai_count = sum(1 for o in outcomes if o == "Tài")
    xiu_count = sum(1 for o in outcomes if o == "Xỉu")
    total_n = len(outcomes)

    last_side, bet_len = _current_streak(outcomes)
    xen_ke_len = _alternating_streak(outcomes)

    tai_score = (tai_count + 5.0) / (total_n + 10.0)

    reasons = []
    method = "thong_ke_xac_suat_ket_hop"
    pattern = "Bình thường"

    if bet_len >= 4:
        pattern = f"Cầu bệt {last_side} ({bet_len} phiên)"
        if bet_len >= 6:
            if last_side == "Tài":
                tai_score -= 0.12
            else:
                tai_score += 0.12
            reasons.append(f"Cầu bệt {last_side} kéo dài {bet_len} phiên, tăng khả năng đảo chiều.")
        else:
            if last_side == "Tài":
                tai_score += 0.08
            else:
                tai_score -= 0.08
            reasons.append(f"Đang đi cầu bệt {last_side} {bet_len} phiên.")
    elif xen_ke_len >= 3:
        pattern = f"Cầu xen kẽ ({xen_ke_len} nhịp)"
        next_alt = "Xỉu" if last_side == "Tài" else "Tài"
        if next_alt == "Tài":
            tai_score += 0.09
        else:
            tai_score -= 0.09
        reasons.append(f"Phát hiện chuỗi xen kẽ {xen_ke_len} phiên, ưu tiên nhịp tiếp theo là {next_alt}.")
    else:
        pattern = f"Chuỗi {last_side} x{bet_len}"
        reasons.append(f"Phiên gần nhất về {last_side} (chuỗi hiện tại {bet_len} phiên).")

    last_10_sums = sums[-10:]
    if last_10_sums:
        avg_sum = sum(last_10_sums) / len(last_10_sums)
        if avg_sum >= 12.0:
            tai_score -= 0.04
            reasons.append(f"Trung bình tổng 10 phiên cao ({avg_sum:.1f}), áp lực điều chỉnh nhẹ về Xỉu.")
        elif avg_sum <= 9.0:
            tai_score += 0.04
            reasons.append(f"Trung bình tổng 10 phiên thấp ({avg_sum:.1f}), áp lực điều chỉnh nhẹ về Tài.")

    tai_score = max(0.20, min(0.80, tai_score))
    xiu_score = 1.0 - tai_score

    du_doan = "Tài" if tai_score >= xiu_score else "Xỉu"
    chosen_prob = tai_score if du_doan == "Tài" else xiu_score
    do_tin_cay = round(min(95.0, max(50.0, abs(chosen_prob - 0.5) * 200.0 + 50.0)), 1)

    return {
        "du_doan": du_doan,
        "xac_suat_tai": round(tai_score * 100.0, 1),
        "xac_suat_xiu": round(xiu_score * 100.0, 1),
        "do_tin_cay": do_tin_cay,
        "phuong_phap": method,
        "mau_cau": pattern,
        "ly_do": " ".join(reasons),
        "so_phien_phan_tich": total_n,
        "thong_ke_nhanh_100_phien": {
            "tai": tai_count,
            "xiu": xiu_count,
        },
    }


def calculate_statistics(sessions, limit=100):
    ordered_desc = sorted(sessions, key=lambda x: int(x.get("GameSessionID", 0)), reverse=True)
    subset = ordered_desc[:limit]
    ordered_asc = list(reversed(subset))

    total = len(subset)
    if total == 0:
        return {
            "tong_phien": 0,
            "tai": 0,
            "xiu": 0,
            "ty_le_tai": 0.0,
            "ty_le_xiu": 0.0,
            "diem_trung_binh": 0.0,
            "diem_cao_nhat": 0,
            "diem_thap_nhat": 0,
            "chuoi_bet_tai_max": 0,
            "chuoi_bet_xiu_max": 0,
            "chuoi_hien_tai": {"loai": None, "so_phien": 0},
            "tan_suat_mat_xuc_xac": {str(i): 0 for i in range(1, 7)},
            "phien_moi_nhat": None,
        }

    tai = 0
    xiu = 0
    dice_counter = Counter()
    dice_sums = []

    max_tai = 0
    max_xiu = 0
    cur_tai = 0
    cur_xiu = 0

    for item in ordered_asc:
        label = get_outcome_label(item)
        if label == "Tài":
            tai += 1
            cur_tai += 1
            cur_xiu = 0
            if cur_tai > max_tai:
                max_tai = cur_tai
        else:
            xiu += 1
            cur_xiu += 1
            cur_tai = 0
            if cur_xiu > max_xiu:
                max_xiu = cur_xiu

        s = int(item.get("DiceSum", 0))
        dice_sums.append(s)

        for key in ("Dice1", "Dice2", "Dice3"):
            val = item.get(key)
            if isinstance(val, int) and 1 <= val <= 6:
                dice_counter[str(val)] += 1

    last_label = get_outcome_label(ordered_asc[-1])
    cur_streak_len = cur_tai if last_label == "Tài" else cur_xiu

    return {
        "tong_phien": total,
        "tai": tai,
        "xiu": xiu,
        "ty_le_tai": round((tai / total) * 100.0, 2),
        "ty_le_xiu": round((xiu / total) * 100.0, 2),
        "diem_trung_binh": round(sum(dice_sums) / total, 2),
        "diem_cao_nhat": max(dice_sums),
        "diem_thap_nhat": min(dice_sums),
        "chuoi_bet_tai_max": max_tai,
        "chuoi_bet_xiu_max": max_xiu,
        "chuoi_hien_tai": {
            "loai": last_label,
            "so_phien": cur_streak_len,
        },
        "tan_suat_mat_xuc_xac": {str(i): dice_counter[str(i)] for i in range(1, 7)},
        "phien_moi_nhat": ordered_desc[0],
    }
