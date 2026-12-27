"""Local academic deployment, no default passwords or remote exposure."""
import os
from urllib.parse import quote_plus
SECRET_KEY=os.environ['SUPERSET_SECRET_KEY']
SQLALCHEMY_DATABASE_URI='postgresql+psycopg2://binance_admin:'+quote_plus(os.environ['MARKET_DB_PASSWORD'])+'@market-db:5432/binance'
WTF_CSRF_ENABLED=True
SQLALCHEMY_TRACK_MODIFICATIONS=False
# The summary cards and the candlestick chart are drawn by views of the local database.
# Only drawing tags are added; scripts and event handlers stay forbidden.
HTML_SANITIZATION_SCHEMA_EXTENSIONS={
    'tagNames':['svg','g','rect','line','path','text','title'],
    'attributes':{'*':['className','viewBox','width','height','x','y','x1','x2','y1','y2','d','fill','stroke',
                       'strokeWidth','strokeDasharray','opacity','textAnchor','fontSize','fontWeight','role','ariaLabel']},
}
