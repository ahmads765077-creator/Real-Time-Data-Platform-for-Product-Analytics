#!/bin/bash
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo -e "${BLUE}📋 DATA PLATFORM LOGS VIEWER${NC}"
echo -e "${BLUE}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
echo ""

show_description() {
    case $1 in
        "all")
            echo -e "${YELLOW}📊 ALL SERVICES${NC}"
            echo "Shows logs from all 13 platform services simultaneously"
            ;;
        "zookeeper")
            echo -e "${YELLOW}🐘 ZOOKEEPER${NC}"
            echo "Purpose: Kafka cluster coordination and configuration management"
            echo "Port: 2181"
            echo "Function: Manages Kafka brokers, maintains metadata, handles leader election"
            ;;
        "kafka")
            echo -e "${YELLOW}📨 KAFKA BROKER${NC}"
            echo "Purpose: Distributed event streaming platform"
            echo "Ports: 9092 (internal), 9093 (external)"
            echo "Function: Message broker for real-time events (price changes, ingestion events)"
            echo "Topics: product-events, ingestion-events"
            ;;
        "postgres")
            echo -e "${YELLOW}🗄️  POSTGRESQL DATABASE${NC}"
            echo "Purpose: Primary data storage"
            echo "Port: 5433 (external mapping to 5432)"
            echo "Function: Stores products, user searches, watchlists, shopping lists, price history, metadata catalog"
            echo "Tables: 8 (products, user_searches, watchlist, shopping_list, price_history, dataset_metadata, data_lineage, data_quality)"
            ;;
        "redis")
            echo -e "${YELLOW}⚡ REDIS CACHE${NC}"
            echo "Purpose: In-memory caching and session storage"
            echo "Port: 6380 (external mapping to 6379)"
            echo "Function: Caches product prices, session data, notifications, reduces database load"
            ;;
        "minio")
            echo -e "${YELLOW}🪣 MINIO DATA LAKE${NC}"
            echo "Purpose: S3-compatible object storage (Data Lake)"
            echo "Ports: 9000 (API), 9001 (Console)"
            echo "Function: Stores raw data, cleaned data, curated datasets, analytics outputs, event archives"
            echo "Zones: raw/, clean/, curated/, analytics/, events/"
            ;;
        "data-lake-manager")
            echo -e "${YELLOW}🌊 DATA LAKE MANAGER${NC}"
            echo "Purpose: MinIO operations wrapper and utility service"
            echo "Function: Provides Python SDK for data lake operations, manages bucket operations"
            echo "Used by: All services that need data lake access"
            ;;
        "metadata-service")
            echo -e "${YELLOW}📚 METADATA CATALOG SERVICE${NC}"
            echo "Purpose: Data governance and catalog management"
            echo "Port: 8001"
            echo "Function: Manages dataset metadata, lineage tracking, quality metrics"
            echo "API Endpoints: /metadata, /lineage, /quality, /stats"
            ;;
        "ingestion-orchestrator")
            echo -e "${YELLOW}📥 INGESTION ORCHESTRATOR${NC}"
            echo "Purpose: Multi-source data ingestion pipeline"
            echo "Function: Ingests CSV/JSON files, registers metadata, loads to DB, publishes Kafka events"
            echo "Sources: products.csv, competitor_prices.json (extensible)"
            echo "Output: Raw data to s3://raw/, metadata registration, Kafka events"
            ;;
        "kafka-producer")
            echo -e "${YELLOW}🔄 KAFKA PRODUCER (Legacy)${NC}"
            echo "Purpose: Price change simulation and event generation"
            echo "Function: Loads initial data, simulates price changes every 30s, publishes to Kafka"
            echo "Note: Partially replaced by ingestion-orchestrator but still handles price simulation"
            ;;
        "stream-processor")
            echo -e "${YELLOW}⚡ STREAM PROCESSOR${NC}"
            echo "Purpose: Real-time event processing"
            echo "Function: Consumes Kafka events, updates watchlists, sends notifications, archives to data lake"
            echo "Processing: Real-time (<1s latency), event-driven architecture"
            ;;
        "batch-processor")
            echo -e "${YELLOW}📊 BATCH PROCESSOR${NC}"
            echo "Purpose: Scheduled analytics and data processing"
            echo "Function: Runs every 5 minutes, generates 7 types of analytics, exports to data lake, cleanup"
            echo "Analytics: Product, Category, Store, Price Trends, User Behavior, Comparative, Quality"
            echo "Output: Console reports + Parquet files to s3://analytics/"
            ;;
        "api")
            echo -e "${YELLOW}🌐 MAIN API SERVICE${NC}"
            echo "Purpose: REST API for application features"
            echo "Port: 8000"
            echo "Function: Product search, recommendations, watchlist, shopping list management"
            echo "Endpoints: /search, /recommendations, /watchlist, /shopping-list, /notifications"
            ;;
        "frontend")
            echo -e "${YELLOW}🖥️  MAIN FRONTEND${NC}"
            echo "Purpose: User-facing web interface"
            echo "Port: 8501"
            echo "Function: Product search UI, watchlist management, shopping cart, user interactions"
            echo "Tech: Streamlit"
            ;;
        "analytics-dashboard")
            echo -e "${YELLOW}📈 ANALYTICS DASHBOARD${NC}"
            echo "Purpose: Advanced analytics visualization"
            echo "Port: 8502"
            echo "Function: Interactive dashboards with Plotly charts, 5 pages of analytics"
            echo "Pages: Overview, Product Analytics, Price Trends, User Behavior, Data Quality"
            ;;
    esac
    echo ""
}

echo "Select service to view logs:"
echo ""
echo -e "${GREEN}═══ INFRASTRUCTURE SERVICES ═══${NC}"
echo "  1)  All services"
echo "  2)  Zookeeper (Kafka coordination)"
echo "  3)  Kafka (Message broker)"
echo "  4)  PostgreSQL (Database)"
echo "  5)  Redis (Cache)"
echo "  6)  MinIO (Data Lake)"
echo ""
echo -e "${GREEN}═══ PLATFORM SERVICES ═══${NC}"
echo "  7)  Data Lake Manager"
echo "  8)  Metadata Service (Catalog)"
echo "  9)  Ingestion Orchestrator"
echo "  10) Kafka Producer (Legacy)"
echo ""
echo -e "${GREEN}═══ PROCESSING SERVICES ═══${NC}"
echo "  11) Stream Processor (Real-time)"
echo "  12) Batch Processor (Analytics)"
echo ""
echo -e "${GREEN}═══ APPLICATION SERVICES ═══${NC}"
echo "  13) Main API"
echo "  14) Frontend (User UI)"
echo "  15) Analytics Dashboard"
echo ""
read -p "Enter choice (1-15): " choice

case $choice in
    1)
        show_description "all"
        echo "Starting log stream for ALL services..."
        docker-compose logs -f
        ;;
    2)
        show_description "zookeeper"
        echo "Starting log stream..."
        docker-compose logs -f zookeeper
        ;;
    3)
        show_description "kafka"
        echo "Starting log stream..."
        docker-compose logs -f kafka
        ;;
    4)
        show_description "postgres"
        echo "Starting log stream..."
        docker-compose logs -f postgres
        ;;
    5)
        show_description "redis"
        echo "Starting log stream..."
        docker-compose logs -f redis
        ;;
    6)
        show_description "minio"
        echo "Starting log stream..."
        docker-compose logs -f minio
        ;;
    7)
        show_description "data-lake-manager"
        echo "Starting log stream..."
        docker-compose logs -f data-lake-manager
        ;;
    8)
        show_description "metadata-service"
        echo "Starting log stream..."
        docker-compose logs -f metadata-service
        ;;
    9)
        show_description "ingestion-orchestrator"
        echo "Starting log stream..."
        docker-compose logs -f ingestion-orchestrator
        ;;
    10)
        show_description "kafka-producer"
        echo "Starting log stream..."
        docker-compose logs -f kafka-producer
        ;;
    11)
        show_description "stream-processor"
        echo "Starting log stream..."
        docker-compose logs -f stream-processor
        ;;
    12)
        show_description "batch-processor"
        echo "Starting log stream..."
        docker-compose logs -f batch-processor
        ;;
    13)
        show_description "api"
        echo "Starting log stream..."
        docker-compose logs -f api
        ;;
    14)
        show_description "frontend"
        echo "Starting log stream..."
        docker-compose logs -f frontend
        ;;
    15)
        show_description "analytics-dashboard"
        echo "Starting log stream..."
        docker-compose logs -f analytics-dashboard
        ;;
    *)
        echo "Invalid choice"
        exit 1
        ;;
esac