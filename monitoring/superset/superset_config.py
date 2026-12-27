"""Local academic deployment, no default passwords or remote exposure."""
import os
from urllib.parse import quote_plus
SECRET_KEY=os.environ['SUPERSET_SECRET_KEY']
SQLALCHEMY_DATABASE_URI='postgresql+psycopg2://binance_admin:'+quote_plus(os.environ['MARKET_DB_PASSWORD'])+'@market-db:5432/binance'
WTF_CSRF_ENABLED=True
SQLALCHEMY_TRACK_MODIFICATIONS=False
FEATURE_FLAGS={'HORIZONTAL_FILTER_BAR':True}
BABEL_DEFAULT_LOCALE='fr'
LANGUAGES={'fr':{'flag':'fr','name':'Français'},'en':{'flag':'us','name':'English'}}
