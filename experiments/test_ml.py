"""Calendar, leakage and finite-value regressions for M1."""
from datetime import date

from experiments.m1 import calendar,change,prepare


def sample():
    months=calendar(date(2010,1,1),date(2015,12,1))
    return months,{"gas":{m:3+i/100 for i,m in enumerate(months)},
                   "wti":{m:70+i/10 for i,m in enumerate(months)}}


def test_gas_labels_are_observed_and_monthly():
    months,series=sample()
    series["gas"].update(dict(zip(months[:4],[3.,None,4.,3.5])))
    series["gas"][months[4]]=None
    design,_=prepare(series,date(2016,1,1))
    assert [r["value"][4] for r in design["rows"][:4]]==[None,None,-.125,None]
    assert [r["reason"] for r in design["rows"][:2]]==["missing_actual","invalid_base"]
    assert change(3.,0.) is None and change(3.,float("inf")) is None


def test_coverage_is_train_observed_and_independent_of_test():
    months,series=sample()
    series["wti"]={m:55. for i,m in enumerate(months) if i%2==0 or i>=49}
    one,_=prepare(series,date(2016,1,1))
    series["wti"]={m:v for m,v in series["wti"].items() if m<months[49]}
    two,_=prepare(series,date(2016,1,1))
    assert one["boundaries"]==two["boundaries"] and one["features"]==two["features"]
    assert one["coverage"]["wti"]["observed_coverage"]<.7
    assert one["coverage"]["wti"]["train_available_after_fill"]==one["coverage"]["wti"]["train_months"]
    assert not one["coverage"]["wti"]["kept"] and one["coverage"]["gas"]["kept"]


def test_open_month_excluded_and_predictor_fill_limited():
    months,series=sample()
    start=9
    series["wti"].pop(months[start]); series["wti"].pop(months[start+1])
    series["gas"][date(2016,1,1)]=500.
    design,_=prepare(series,date(2016,1,15))
    assert design["months"][-1]==months[-1]
    assert design["scoring"][-1][2]==series["gas"][months[-1]]
    assert [(r["month"],r["age_months"]) for r in design["imputation"] if r["series"]=="wti"]==[(months[start],1)]
