from src.ast_parser import parse_query
from src.feature_ranker import build_feature_rank, reorder_feature_vector
from src.spjg_extractor import SPJGFeature, SPJGProfile, extract_spjg
from tests.unit.pipeline_harness import rank_profiles


def test_build_feature_rank_orders_by_weighted_frequency():
    frequent, rank = build_feature_rank(
        {
            "J:table(system.billing.usage)": 100,
            "G:dim(workspace_name)": 60,
            "A:func(SUM,usage_quantity)": 55,
            "P:where(usage_date BETWEEN ?,?)": 1,
        },
        min_support=2,
    )

    assert "P:where(usage_date BETWEEN ?,?)" not in frequent
    assert rank["J:table(system.billing.usage)"] < rank["G:dim(workspace_name)"]
    assert rank["G:dim(workspace_name)"] < rank["A:func(SUM,usage_quantity)"]


def test_reorder_feature_vector_filters_infrequent_features_but_keeps_ranked_semantics():
    rank = {
        "J:table(system.billing.usage)": 0,
        "G:dim(workspace_name)": 1,
        "A:func(SUM,usage_quantity)": 2,
    }
    vector = [
        "A:func(SUM,usage_quantity)",
        "P:where(usage_date BETWEEN ?,?)",
        "G:dim(workspace_name)",
        "J:table(system.billing.usage)",
    ]

    assert reorder_feature_vector(vector, rank) == [
        "J:table(system.billing.usage)",
        "G:dim(workspace_name)",
        "A:func(SUM,usage_quantity)",
    ]


def test_weighted_rank_uses_query_weights_for_support():
    sql = "SELECT usage_date, SUM(usage_quantity) FROM system.billing.usage GROUP BY usage_date"
    profiles = [extract_spjg(parse_query(sql)), extract_spjg(parse_query(sql))]

    corpus = rank_profiles(profiles, min_support=2, weights=[100, 1])

    assert any(feature.startswith("G:dim(") and "usage_date" in feature for feature in corpus.feature_rank)
    assert "A:func(SUM,usage_quantity)" in corpus.feature_rank


def test_weighted_rank_rewards_features_from_richer_vectors():
    parsed = parse_query("SELECT 1")
    rich_feature = "J:table(main.sales.orders)"
    lone_feature = "J:table(main.finance.singleton)"

    profiles = [
        SPJGProfile(
            parsed_query=parsed,
            features=[
                SPJGFeature("J", rich_feature),
                SPJGFeature("G", "G:dim(main.sales.orders.region)"),
                SPJGFeature("A", "A:func(SUM,main.sales.orders.amount)"),
            ],
        ),
        SPJGProfile(
            parsed_query=parsed,
            features=[
                SPJGFeature("J", rich_feature),
                SPJGFeature("G", "G:dim(main.sales.orders.segment)"),
                SPJGFeature("A", "A:func(COUNT,main.sales.orders.id)"),
            ],
        ),
        SPJGProfile(
            parsed_query=parsed,
            features=[SPJGFeature("J", lone_feature)],
        ),
    ]

    corpus = rank_profiles(profiles, min_support=1, weights=[2, 2, 10])

    assert corpus.feature_frequencies[rich_feature] == 12
    assert corpus.feature_frequencies[lone_feature] == 10
    assert corpus.feature_rank[rich_feature] < corpus.feature_rank[lone_feature]
