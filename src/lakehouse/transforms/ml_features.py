"""Feature table + model cho bài toán bán chéo bảo hiểm (insurance cross-sell propensity).

Bài toán: KH cá nhân CHƯA có hợp đồng bảo hiểm đang hiệu lực -> xác suất sẽ mua.
Nhãn (label): KH đang có hợp đồng INFORCE tại ngày as_of (học "KH giống người đã mua").
Khi có đủ lịch sử, `label_mode="future"` lấy nhãn = mua MỚI trong `horizon_days` sau as_of,
feature chỉ dùng dữ liệu <= as_of (point-in-time, không rò rỉ nhãn).

Feature (1 dòng / KH / as_of_date) - tất cả từ Silver, không dùng bảng bảo hiểm:
    hồ sơ      : tuổi, thu nhập (log), segment, số năm quan hệ, tỉnh
    tiền gửi   : số TK mở, tổng số dư VND, có TD / ISA, tỷ trọng CASA
    vay        : số khoản vay, dư nợ, DPD lớn nhất
    thẻ        : số thẻ, hạng thẻ cao nhất, hạn mức, chi tiêu 30 ngày, tỷ lệ chi du lịch /
                 y tế / giáo dục (MCC 4511, 7011, 8062, 8220), giao dịch nước ngoài
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# MCC ngành hàng "phong cách sống" gợi ý nhu cầu bảo hiểm:
# 4511 hãng bay, 7011 khách sạn, 8062 bệnh viện, 8220 trường đại học
LIFESTYLE_MCC = ["4511", "7011", "8062", "8220"]
# Hạng thẻ -> số để lấy MAX (thẻ cao nhất của KH). CORPORATE ngang GOLD.
GRADE_RANK = {"CLASSIC": 1, "GOLD": 2, "PLATINUM": 3, "PREMIUM": 4, "CORPORATE": 2}
SEGMENTS = ["MASS", "AFFLUENT", "PRIORITY", "SME"]

# Cột đưa vào model, đúng thứ tự này (model nhận ma trận theo thứ tự cột)
NUMERIC_FEATURES = [
    # hồ sơ
    "age",
    "log_income",
    "tenure_years",
    "is_affluent_plus",
    # tiền gửi
    "deposit_accounts",
    "deposit_balance_vnd_log",
    "has_term_deposit",
    "has_isa",
    "casa_share",
    # vay
    "loan_count",
    "loan_balance_vnd_log",
    "max_dpd",
    # thẻ
    "card_count",
    "max_card_grade",
    "credit_limit_log",
    "card_spend_30d_log",
    "lifestyle_spend_share",
    "xborder_spend_share",
    "card_txn_30d",
    # segment one-hot (1 cột / segment của SEGMENTS, cùng thứ tự)
    "segment_mass",
    "segment_affluent",
    "segment_priority",
    "segment_sme",
]


def _log1p(c: str) -> F.Column:
    """log(1 + x) cho cột tiền: NULL -> 0, số âm -> 0 (log của số âm không xác định).
    Log để số dư vài triệu và vài tỷ không chênh nhau quá xa. Ví dụ 0 -> 0, 999 -> 6.9."""
    value = F.coalesce(F.col(c).cast("double"), F.lit(0.0))
    not_negative = F.greatest(value, F.lit(0.0))
    return F.log1p(not_negative)


def _share(part: F.Column, total: F.Column) -> F.Column:
    """Tỷ trọng part / total; total = 0 (số dư 0, hoàn tiền bù hết chi tiêu) -> NULL (sau đó
    fillna 0). Không chia thẳng: serverless bật ANSI mode, chia cho 0 làm hỏng cả job."""
    return F.when(total != 0, part / total)


def _sum_if(cond: F.Column, value: F.Column) -> F.Column:
    """SUM(CASE WHEN cond THEN value ELSE 0 END)."""
    return F.sum(F.when(cond, value).otherwise(0))


def _profile_features(customers: DataFrame, day: F.Column) -> DataFrame:
    """Hồ sơ KH cá nhân (CN). 1 dòng / customer_id.

    Ví dụ KH sinh 01/11/1990, mở quan hệ 01/11/2020, as_of 01/11/2026, segment AFFLUENT
        -> age 36.0, tenure_years 6.0, is_affluent_plus 1, segment_affluent 1, các segment khác 0.
    """
    individuals = customers.filter("cust_type = 'CN'")
    income = F.coalesce(F.col("monthly_income").cast("double"), F.lit(0.0))
    segment = F.col("segment")
    return individuals.select(
        "customer_id",
        "segment",
        "province",
        (F.months_between(day, "dob") / 12).alias("age"),
        F.log1p(income).alias("log_income"),
        (F.months_between(day, "open_date") / 12).alias("tenure_years"),
        segment.isin("AFFLUENT", "PRIORITY").cast("int").alias("is_affluent_plus"),
        (segment == "MASS").cast("int").alias("segment_mass"),
        (segment == "AFFLUENT").cast("int").alias("segment_affluent"),
        (segment == "PRIORITY").cast("int").alias("segment_priority"),
        (segment == "SME").cast("int").alias("segment_sme"),
    )


def _deposit_features(accounts: DataFrame, fx: DataFrame | None) -> DataFrame:
    """Tiền gửi đang mở (không phải vay, không CLOSED), quy VND. 1 dòng / customer_id.

    Thiếu tỷ giá (hoặc không truyền fx) -> coi tỷ giá = 1.
    Ví dụ KH có CASA 100 VND và TD 10 USD (tỷ giá 25.000) -> deposit_accounts 2,
        deposit_balance_vnd 250.100, has_term_deposit 1, casa_share 100 / 250.100.
    """
    is_deposit = F.col("product_type") != "LOAN"
    is_open = F.col("status") != "CLOSED"
    deposits = accounts.filter(is_deposit & is_open)
    if fx is not None:
        deposits = deposits.join(fx.select("currencycd", "rate_to_vnd"), "currencycd", "left")
    else:
        deposits = deposits.withColumn("rate_to_vnd", F.lit(1.0))
    rate = F.coalesce("rate_to_vnd", F.lit(1.0))
    deposits = deposits.withColumn("bal_vnd", F.col("balance") * rate)

    product = F.col("product_type")
    is_casa = product.isin("CASA", "PAYROLL", "STUDYSAVE")  # tiền gửi không kỳ hạn
    return deposits.groupBy("customer_id").agg(
        F.count("*").alias("deposit_accounts"),
        F.sum("bal_vnd").alias("deposit_balance_vnd"),
        F.max((product == "TD").cast("int")).alias("has_term_deposit"),  # có >= 1 TK TD
        F.max((product == "ISA").cast("int")).alias("has_isa"),
        _share(_sum_if(is_casa, F.col("bal_vnd")), F.sum("bal_vnd")).alias("casa_share"),
    )


def _loan_features(loans: DataFrame, day: F.Column) -> DataFrame:
    """Khoản vay của ngày as_of. 1 dòng / customer_id.

    loan_balance_vnd ưu tiên dư nợ quy đổi (ducuoiqd), thiếu thì dùng dư nợ nguyên tệ (ducuoi).
    max_dpd = số ngày quá hạn lớn nhất (songay_nqh) trong các khoản vay của KH.
    """
    loans_today = loans.filter(F.col("as_of_date") == day)
    return loans_today.groupBy("customer_id").agg(
        F.count("*").alias("loan_count"),
        F.sum(F.coalesce("ducuoiqd", "ducuoi")).alias("loan_balance_vnd"),
        F.max("songay_nqh").alias("max_dpd"),
    )


def _card_features(cards: DataFrame) -> DataFrame:
    """Thẻ ACTIVE. 1 dòng / customer_id. Ví dụ thẻ GOLD + thẻ PLATINUM -> max_card_grade 3."""
    # create_map cần list phẳng [k1, v1, k2, v2, ...]
    map_entries = []
    for grade, rank in GRADE_RANK.items():
        map_entries.append(F.lit(grade))
        map_entries.append(F.lit(rank))
    grade_to_rank = F.create_map(*map_entries)

    active_cards = cards.filter("status = 'ACTIVE'")
    return active_cards.groupBy("customer_id").agg(
        F.count("*").alias("card_count"),
        F.max(grade_to_rank[F.col("card_grade")]).alias("max_card_grade"),
        F.sum("credit_limit").alias("credit_limit"),
    )


def _spend_features(
    card_txns: DataFrame, cards: DataFrame, day: F.Column, window_days: int
) -> DataFrame:
    """Chi tiêu thẻ trong `window_days` ngày tính tới as_of (gồm cả as_of). 1 dòng / customer_id.

    Ví dụ window_days = 30, as_of 30/11 -> giao dịch 01/11..30/11. Chi tiêu 1.000 trong đó
    khách sạn (7011) 200, nước ngoài 300 -> lifestyle_spend_share 0.2, xborder_spend_share 0.3.
    """
    window_start = F.date_sub(day, window_days - 1)
    in_window = card_txns.filter(F.to_date("txn_ts").between(window_start, day))
    # gắn KH qua thẻ (INNER: giao dịch của thẻ lạ bị bỏ)
    txns = in_window.join(cards.select("card_no", "customer_id"), "card_no")

    amount = F.col("amount")
    is_lifestyle = F.col("mcc").isin(*LIFESTYLE_MCC)
    is_xborder = F.col("location") == "XBORDER"
    return txns.groupBy("customer_id").agg(
        F.count("*").alias("card_txn_30d"),
        F.sum("amount").alias("card_spend_30d"),
        _share(_sum_if(is_lifestyle, amount), F.sum("amount")).alias("lifestyle_spend_share"),
        _share(_sum_if(is_xborder, amount), F.sum("amount")).alias("xborder_spend_share"),
    )


def build_customer_features(
    as_of_date: str,
    customers: DataFrame,
    accounts: DataFrame,
    loans: DataFrame,
    cards: DataFrame,
    card_txns: DataFrame,
    fx: DataFrame | None = None,
    window_days: int = 30,
) -> DataFrame:
    """Bảng feature 1 dòng / KH cá nhân (CN) / as_of_date.

    Input : customers = bản hiện hành tại as_of; accounts = tài khoản; loans = snapshot khoản
            vay (lọc đúng ngày as_of trong hàm); cards = thẻ; card_txns = giao dịch hợp lệ
            (lọc cửa sổ `window_days` ngày <= as_of trong hàm); fx = tỷ giá (None -> 1).
    Output: (customer_id, as_of_date, segment, province, *NUMERIC_FEATURES).
            KH không có tiền gửi / vay / thẻ -> feature của phần đó = 0. age, log_income,
            tenure_years giữ NULL nếu thiếu (model tự xử lý giá trị thiếu).
    """
    day = F.lit(as_of_date).cast("date")

    # Bước 1: từng nhóm feature, mỗi nhóm 1 dòng / customer_id
    profile = _profile_features(customers, day)
    deposits = _deposit_features(accounts, fx)
    loan_f = _loan_features(loans, day)
    card_f = _card_features(cards)
    spend = _spend_features(card_txns, cards, day, window_days)

    # Bước 2: gắn vào hồ sơ KH. LEFT JOIN: KH không có sản phẩm vẫn giữ (feature NULL -> 0 ở
    # bước 4)
    out = profile
    out = out.join(deposits, "customer_id", "left")
    out = out.join(loan_f, "customer_id", "left")
    out = out.join(card_f, "customer_id", "left")
    out = out.join(spend, "customer_id", "left")

    # Bước 3: cột tiền -> log, bỏ cột gốc
    out = out.withColumn("deposit_balance_vnd_log", _log1p("deposit_balance_vnd"))
    out = out.withColumn("loan_balance_vnd_log", _log1p("loan_balance_vnd"))
    out = out.withColumn("credit_limit_log", _log1p("credit_limit"))
    out = out.withColumn("card_spend_30d_log", _log1p("card_spend_30d"))
    out = out.drop("deposit_balance_vnd", "loan_balance_vnd", "credit_limit", "card_spend_30d")

    # Bước 4: thiếu = 0, trừ 3 feature hồ sơ (không có tuổi khác với 0 tuổi)
    keep_null = ("age", "log_income", "tenure_years")
    fill_zero = [c for c in NUMERIC_FEATURES if c not in keep_null]
    out = out.fillna(0, subset=fill_zero)
    out = out.withColumn("as_of_date", day)
    return out.select("customer_id", "as_of_date", "segment", "province", *NUMERIC_FEATURES)


def build_labels(
    policies: DataFrame, as_of_date: str, mode: str = "holder", horizon_days: int = 90
) -> DataFrame:
    """Nhãn (customer_id, label = 1) cho KH dương tính; KH khác không có dòng (label 0 khi nối
    ở training_set).

    mode = "holder": KH có HĐ INFORCE bắt đầu <= as_of.
    mode = "future": KH mua HĐ mới trong (as_of, as_of + horizon_days] - dùng khi đã có lịch
                     sử đủ dài. Ví dụ as_of 01/08, horizon 90 -> HĐ bắt đầu 02/08..30/10.
    """
    day = F.lit(as_of_date).cast("date")
    policies = policies.filter(F.col("customer_id").isNotNull())
    if mode == "holder":
        in_force = F.col("status") == "INFORCE"
        started = F.col("start_date") <= day
        positives = policies.filter(in_force & started)
    elif mode == "future":
        after_day = F.col("start_date") > day
        within_horizon = F.col("start_date") <= F.date_add(day, horizon_days)
        positives = policies.filter(after_day & within_horizon)
    else:
        raise ValueError(mode)
    customers = positives.select("customer_id").distinct()
    return customers.withColumn("label", F.lit(1))


def training_set(
    features: DataFrame,
    labels: DataFrame,
    policies: DataFrame | None = None,
    as_of_date: str | None = None,
    mode: str = "holder",
) -> DataFrame:
    """Nối feature + nhãn (KH không có nhãn -> 0). Ở mode future bỏ KH đã có HĐ trước as_of
    (không còn là khách tiềm năng)."""
    df = features.join(labels, "customer_id", "left").fillna(0, subset=["label"])
    if mode == "future" and policies is not None and as_of_date:
        bought_before = policies.filter(F.col("start_date") <= F.lit(as_of_date).cast("date"))
        had_policy = bought_before.select("customer_id").distinct()
        # left_anti = giữ dòng KHÔNG có trong had_policy
        df = df.join(had_policy, "customer_id", "left_anti")
    return df


# ---------------------------------------------------------------- model (pandas / sklearn)
def _new_model(seed: int):
    from sklearn.ensemble import HistGradientBoostingClassifier

    return HistGradientBoostingClassifier(
        max_iter=200, learning_rate=0.05, class_weight="balanced", random_state=seed
    )


def score_metrics(y, p, n_train: int) -> dict:
    from sklearn.metrics import average_precision_score, roc_auc_score

    return {
        "roc_auc": float(roc_auc_score(y, p)),
        "pr_auc": float(average_precision_score(y, p)),
        "base_rate": float(y.mean()),
        "lift_top10": lift_at(y.to_numpy(), p, 0.10),
        "n_train": int(n_train),
        "n_test": int(len(y)),
    }


def train_model(pdf, seed: int = 42, test_size: float = 0.25):
    """Huấn luyện HistGradientBoosting trên pandas DataFrame từ training_set(), đánh giá trên
    phần chia NGẪU NHIÊN (cùng ngày as_of). Trả về (model, metrics). Không phụ thuộc MLflow."""
    from sklearn.model_selection import train_test_split

    X = pdf[NUMERIC_FEATURES].astype(float)
    y = pdf["label"].astype(int)
    X_tr, X_te, y_tr, y_te = train_test_split(
        X, y, test_size=test_size, random_state=seed, stratify=y
    )
    model = _new_model(seed).fit(X_tr, y_tr)
    return model, score_metrics(y_te, model.predict_proba(X_te)[:, 1], len(y_tr))


def evaluate_out_of_time(train_pdf, test_pdf, seed: int = 42) -> dict:
    """Out-of-time: train trên snapshot CŨ, chấm trên snapshot MỚI (như khi model chạy thật:
    học từ quá khứ, dự đoán tương lai). Chia ngẫu nhiên trong cùng 1 ngày thường cho điểm đẹp
    hơn thực tế vì train / test cùng điều kiện thị trường; độ lệch giữa 2 điểm = mức model
    "già" đi theo thời gian."""
    model = _new_model(seed).fit(
        train_pdf[NUMERIC_FEATURES].astype(float), train_pdf["label"].astype(int)
    )
    p = model.predict_proba(test_pdf[NUMERIC_FEATURES].astype(float))[:, 1]
    return score_metrics(test_pdf["label"].astype(int), p, len(train_pdf))


def out_of_time_train_date(test_as_of: str, available: list[str], gap_days: int) -> str | None:
    """Ngày snapshot để train out-of-time: ngày MUỘN NHẤT có feature thoả ngày + gap <= ngày test.

    gap = horizon_days ở label_mode=future: cửa sổ nhãn của tập train (as_of, as_of + horizon]
    phải kết thúc trước ngày test, nếu không tập train đã "thấy" giai đoạn của tập test.
    Ngày lấy từ bảng feature đã lưu (gold.ins_feature_customer), KHÔNG dựng lại từ Silver:
    Silver tài khoản / thẻ chỉ giữ trạng thái mới nhất -> feature quá khứ sẽ rò rỉ tương lai."""
    from datetime import date, timedelta

    limit = date.fromisoformat(test_as_of) - timedelta(days=max(gap_days, 1))
    older = [d for d in available if date.fromisoformat(d) <= limit]
    return max(older) if older else None


def lift_at(y, scores, top: float) -> float:
    """Tỷ lệ mua trong top x% điểm cao nhất / tỷ lệ mua chung (lift cho chiến dịch).

    Ví dụ 1.000 KH, tỷ lệ mua chung 5%; top 10% (100 KH điểm cao nhất) có 20 KH mua = 20%
        -> lift 4.0 (gọi top 10% hiệu quả gấp 4 lần gọi ngẫu nhiên). Không ai mua -> 0.
    """
    import numpy as np

    n_top = max(1, int(len(y) * top))
    top_idx = np.argsort(-scores)[:n_top]  # vị trí của n_top điểm cao nhất
    base_rate = y.mean()
    if not base_rate:
        return 0.0
    return float(y[top_idx].mean() / base_rate)
