
import re
import logging

from requests import Response

logger = logging.getLogger(__name__)


def next_page(response:Response):

    headers = response.headers
    headers_link = headers.get('link')
    logging.info(f'Link = {headers_link}')

    if not headers_link:
        return None
    
    link_parts = headers_link.split(',')


    for link in link_parts:
        if 'rel="next"' in link:
            next_link = link.split(';')[0]
            next_link = re.search(r"<(.*)>", next_link)
            page_link = next_link.groups()[0]

            page_number = re.search(r"page=(.*)", page_link)
            page = page_number.groups()[0]
            logging.info(f'Page number = {page}')

            return dict(data={'page':page})