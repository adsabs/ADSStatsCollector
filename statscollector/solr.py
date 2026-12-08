import httpx
import ijson
import requests
from urllib.parse import urljoin
from .setup import config, logger

def _updates(solr_url):
    results = {}
    query = 'admin/mbeans?stats=true&cat=UPDATE&wt=json'
    r = requests.get(urljoin(solr_url, query), timeout=30)
    r.raise_for_status()
    j = r.json()
    updateHandler_stats = j.get('solr-mbeans', [{}, {}])[1].get('updateHandler', {}).get('stats', {})
    results['commits'] = updateHandler_stats.get('UPDATE.updateHandler.commits.count')
    results['cumulative_adds'] = updateHandler_stats.get('UPDATE.updateHandler.cumulativeAdds.count')
    results['cumulative_errors'] = updateHandler_stats.get('UPDATE.updateHandler.cumulativeErrors.count')
    results['errors'] = updateHandler_stats.get('UPDATE.updateHandler.errors')
    return results

def _index(solr_url):
    results = {}
    query = 'replication?command=details&wt=json'
    r = requests.get(urljoin(solr_url, query), timeout=30)
    r.raise_for_status()
    j = r.json()
    details = j.get('details', {})
    leader = details.get('leader', {})
    size, unit = details.get('indexSize', "0 GB").split(maxsplit=1)
    if unit == "TB":
        size = float(size) * 1024
    elif unit == "GB":
        size = float(size)
    elif unit == "MB":
        size = float(size) / 1024
    elif unit == "KB":
        size = float(size) / 1024 / 1024
    elif unit == "bytes":
        size = float(size) / 1024 / 1024 / 1024
    results['index_size'] = float("{:.2f}".format(size))
    results['version'] = leader.get('replicableVersion')
    results['generation'] = leader.get('replicableGeneration')
    return results

def _content(solr_url):
    results = {}
    query = 'select?q=*:*&rows=0&stats=true&stats.field=citation_count&stats.field=citation_count_norm'
    r = requests.get(urljoin(solr_url, query), timeout=30)
    r.raise_for_status()
    j = r.json()
    results['num_found'] = j.get('response', {}).get('numFound')
    stats_fields = j.get('stats', {}).get('stats_fields', {})
    results['citation_count'] = stats_fields.get('citation_count', {}).get('sum')
    if results['citation_count']:
        results['citation_count'] = int(results['citation_count'])
    results['citation_count_norm'] = stats_fields.get('citation_count_norm', {}).get('sum')
    if results['citation_count_norm']:
        results['citation_count_norm'] = float("{:.2f}".format(results['citation_count_norm']))
    return results

def stats():
    solr_url = config.get('SOLR_URL')

    results = {}
    try:
        results.update(_updates(solr_url))
    except:
        logger.exception("Failed retreiving update stats from solr")
    try:
        results.update(_index(solr_url))
    except:
        logger.exception("Failed retreiving index stats from solr")
    try:
        results.update(_content(solr_url))
    except:
        logger.exception("Failed retreiving content stats from solr")

    return results


def bibcodes():
    bibcodes = []
    solr_url = config.get('SOLR_URL')
    export_url = solr_url + "export"
    params = {"q": "*:*", "fl": "bibcode", "sort": "bibcode asc"}

    try:
        client = httpx.Client(http1=False, http2=True, timeout=httpx.Timeout(30, read=15))
        with client, client.stream("GET", export_url, params=params) as resp:
            resp.raise_for_status()
            events = ijson.sendable_list()
            parser = ijson.parse_coro(events)
            for chunk in resp.iter_bytes():
                parser.send(chunk)
                for prefix, _, value in events:
                    if prefix == "response.docs.item.bibcode":
                        bibcodes.append(value)
                    elif prefix == "response.docs.item.EXCEPTION":
                        raise Exception(f"Solr reported an error mid-export: {value}")
                del events[:]
            parser.close()
    except Exception as err:
        logger.warning("Failed to export a list of bibcodes from Solr: %s" % err)
        return []
    else:
        return bibcodes

