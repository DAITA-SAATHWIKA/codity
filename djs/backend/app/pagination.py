from fastapi import Query
from sqlalchemy.orm import Query as SAQuery


class PageParams:
    """Shared pagination query params: ?page=1&page_size=20"""

    def __init__(self, page: int = Query(1, ge=1), page_size: int = Query(20, ge=1, le=200)):
        self.page = page
        self.page_size = page_size
        self.offset = (page - 1) * page_size


def paginate(query: SAQuery, params: PageParams):
    total = query.order_by(None).count()
    items = query.offset(params.offset).limit(params.page_size).all()
    return {
        "items": items,
        "page": params.page,
        "page_size": params.page_size,
        "total": total,
        "total_pages": (total + params.page_size - 1) // params.page_size if params.page_size else 0,
    }
