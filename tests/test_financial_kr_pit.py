from decimal import Decimal
from io import BytesIO
import zipfile

import pytest

from price_lab.financial_kr_pit import extract_xbrl_candidates


def _zip(body,name='instance.xbrl'):
    output=BytesIO()
    with zipfile.ZipFile(output,'w') as z:z.writestr(name,body)
    return output.getvalue()


XML=b'''<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
 xmlns:xbrldi="http://xbrl.org/2006/xbrldi" xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
 xmlns:i="https://xbrl.ifrs.org/taxonomy/2024-03-27/ifrs-full">
 <xbrli:context id="c"><xbrli:entity><xbrli:identifier scheme="http://dart.fss.or.kr/ifrs/CIK">00126380</xbrli:identifier>
 <xbrli:segment><xbrldi:explicitMember dimension="i:ConsolidatedAndSeparateFinancialStatementsAxis">i:ConsolidatedMember</xbrldi:explicitMember>
 <xbrldi:explicitMember dimension="i:OtherAxis">i:OtherMember</xbrldi:explicitMember></xbrli:segment></xbrli:entity>
 <xbrli:period><xbrli:startDate>2025-01-01</xbrli:startDate><xbrli:endDate>2025-12-31</xbrli:endDate></xbrli:period></xbrli:context>
 <xbrli:context id="noaxis"><xbrli:entity><xbrli:identifier scheme="http://dart.fss.or.kr/ifrs/CIK">00126380</xbrli:identifier></xbrli:entity><xbrli:period><xbrli:instant>2025-12-31</xbrli:instant></xbrli:period></xbrli:context>
 <xbrli:unit id="ps"><xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:KRW</xbrli:measure></xbrli:unitNumerator><xbrli:unitDenominator><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unitDenominator></xbrli:divide></xbrli:unit>
 <i:DilutedEarningsLossPerShare contextRef="c" unitRef="ps" decimals="INF">6.25</i:DilutedEarningsLossPerShare>
 <i:DilutedEarningsLossPerShare contextRef="noaxis" unitRef="ps" decimals="INF">1</i:DilutedEarningsLossPerShare>
 </xbrli:xbrl>'''


def test_neutral_extraction_keeps_dimensions_exact_value_and_unknown_scope():
    facts=extract_xbrl_candidates(_zip(XML),corp_code='00126380')
    assert len(facts)==2
    assert facts[0]['value']==Decimal('6.25') and facts[0]['unit']=='KRW/share'
    assert facts[0]['scope']=='consolidated' and len(facts[0]['dimensions'])==2
    assert facts[0]['period_start'].isoformat()=='2025-01-01'
    assert facts[1]['scope']=='unknown'
    with pytest.raises(ValueError,match='matching'):extract_xbrl_candidates(_zip(XML),corp_code='00838500')
    spoof=XML.replace(b'https://xbrl.ifrs.org/taxonomy/',b'https://evil.test/xbrl.ifrs.org/taxonomy/')
    assert extract_xbrl_candidates(_zip(spoof),corp_code='00126380')[0]['scope']=='unknown'


def test_legacy_iasb_scope_is_exact_and_bare_share_eps_keeps_unit_unknown():
    old=XML.replace(b'https://xbrl.ifrs.org/taxonomy/2024-03-27/ifrs-full',
                    b'http://xbrl.iasb.org/taxonomy/2010-04-30/ifrs')
    facts=extract_xbrl_candidates(_zip(old),corp_code='00126380')
    assert facts[0]['scope']=='consolidated'
    bare=old.replace(b'<xbrli:divide><xbrli:unitNumerator><xbrli:measure>iso4217:KRW</xbrli:measure></xbrli:unitNumerator><xbrli:unitDenominator><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unitDenominator></xbrli:divide>',
                     b'<xbrli:measure>shares</xbrli:measure>')
    assert extract_xbrl_candidates(_zip(bare),corp_code='00126380')[0]['unit'] is None
    spoof=old.replace(b'http://xbrl.iasb.org/',b'http://evil.test/xbrl.iasb.org/')
    assert extract_xbrl_candidates(_zip(spoof),corp_code='00126380')[0]['scope']=='unknown'


@pytest.mark.parametrize('body',[_zip(b'<!DOCTYPE x [<!ENTITY a "x">]><x/>'),_zip(XML,'../instance.xbrl'),b'not zip'])
def test_extraction_rejects_unsafe_archive(body):
    with pytest.raises(ValueError):extract_xbrl_candidates(body,corp_code='00126380')
