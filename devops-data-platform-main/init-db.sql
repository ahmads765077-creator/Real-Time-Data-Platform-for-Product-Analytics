-- Dataset Metadata Catalog
CREATE TABLE IF NOT EXISTS dataset_metadata (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(255) UNIQUE NOT NULL,
    schema_json JSONB NOT NULL,
    version VARCHAR(50) NOT NULL,
    source VARCHAR(255) NOT NULL,
    source_type VARCHAR(50),
    lake_path VARCHAR(500),
    row_count BIGINT DEFAULT 0,
    size_bytes BIGINT DEFAULT 0,
    last_updated TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    description TEXT,
    tags TEXT[],
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dataset_name ON dataset_metadata(dataset_name);
CREATE INDEX idx_source ON dataset_metadata(source);
CREATE INDEX idx_last_updated ON dataset_metadata(last_updated);

-- Data Lineage Tracking
CREATE TABLE IF NOT EXISTS data_lineage (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(255) NOT NULL,
    parent_dataset VARCHAR(255),
    transformation_type VARCHAR(100),
    processing_job VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (dataset_name) REFERENCES dataset_metadata(dataset_name)
);

CREATE INDEX idx_lineage_dataset ON data_lineage(dataset_name);
CREATE INDEX idx_lineage_parent ON data_lineage(parent_dataset);

-- Data Quality Metrics
CREATE TABLE IF NOT EXISTS data_quality (
    id SERIAL PRIMARY KEY,
    dataset_name VARCHAR(255) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value DECIMAL(10, 4),
    check_passed BOOLEAN,
    checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    details JSONB,
    FOREIGN KEY (dataset_name) REFERENCES dataset_metadata(dataset_name)
);

CREATE INDEX idx_quality_dataset ON data_quality(dataset_name);
CREATE INDEX idx_quality_time ON data_quality(checked_at);

-- ============================================
-- APPLICATION TABLES
-- ============================================

-- Products table
CREATE TABLE IF NOT EXISTS products (
    id SERIAL PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    store VARCHAR(255) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    category VARCHAR(100),
    source_dataset VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_product_name ON products(product_name);
CREATE INDEX idx_store ON products(store);
CREATE INDEX idx_price ON products(price);
CREATE INDEX idx_source_dataset ON products(source_dataset);

-- User searches table
CREATE TABLE IF NOT EXISTS user_searches (
    id SERIAL PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    search_count INTEGER DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(session_id, product_name)
);

CREATE INDEX idx_session_id ON user_searches(session_id);
CREATE INDEX idx_search_product_name ON user_searches(product_name);

-- Watchlist table
CREATE TABLE IF NOT EXISTS watchlist (
    id SERIAL PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    product_id INTEGER REFERENCES products(id),
    marked_price DECIMAL(10, 2) NOT NULL,
    current_price DECIMAL(10, 2) NOT NULL,
    price_changed BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(session_id, product_id)
);

CREATE INDEX idx_watchlist_session ON watchlist(session_id);
CREATE INDEX idx_watchlist_product ON watchlist(product_id);

-- Shopping list table
CREATE TABLE IF NOT EXISTS shopping_list (
    id SERIAL PRIMARY KEY,
    session_id VARCHAR(255) NOT NULL,
    product_id INTEGER REFERENCES products(id),
    product_name VARCHAR(255) NOT NULL,
    store VARCHAR(255) NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    purchased BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_shopping_list_session ON shopping_list(session_id);
CREATE INDEX idx_shopping_list_purchased ON shopping_list(purchased);

-- Price history table
CREATE TABLE IF NOT EXISTS price_history (
    id SERIAL PRIMARY KEY,
    product_id INTEGER REFERENCES products(id),
    old_price DECIMAL(10, 2),
    new_price DECIMAL(10, 2),
    changed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_price_history_product ON price_history(product_id);
CREATE INDEX idx_price_history_time ON price_history(changed_at);

-- ============================================
-- TRIGGERS
-- ============================================

CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER update_products_updated_at BEFORE UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_user_searches_updated_at BEFORE UPDATE ON user_searches
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_watchlist_updated_at BEFORE UPDATE ON watchlist
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_shopping_list_updated_at BEFORE UPDATE ON shopping_list
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_dataset_metadata_updated_at BEFORE UPDATE ON dataset_metadata
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();