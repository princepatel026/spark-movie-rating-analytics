import os
import sys
from reportlab.lib.pagesizes import letter
from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak, KeepTogether, HRFlowable
)
from reportlab.pdfgen import canvas

class NumberedCanvas(canvas.Canvas):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._saved_page_states = []

    def showPage(self):
        self._saved_page_states.append(dict(self.__dict__))
        self._startPage()

    def save(self):
        num_pages = len(self._saved_page_states)
        for state in self._saved_page_states:
            self.__dict__.update(state)
            self.draw_page_decorations(num_pages)
            super().showPage()
        super().save()

    def draw_page_decorations(self, page_count):
        self.saveState()
        # Top banner line on all pages
        self.setStrokeColor(colors.HexColor("#0284c7"))
        self.setLineWidth(3)
        self.line(54, 11 * inch - 25, 8.5 * inch - 54, 11 * inch - 25)

        if self._pageNumber > 1:
            self.setFont("Helvetica-Bold", 8)
            self.setFillColor(colors.HexColor("#475569"))
            self.drawString(54, 11 * inch - 40, "MOVIELENS BIG DATA ENGINEERING PLATFORM")
            self.setFont("Helvetica", 8)
            self.setFillColor(colors.HexColor("#94a3b8"))
            self.drawRightString(8.5 * inch - 54, 11 * inch - 40, "TECHNICAL SPECIFICATION & VIVA GUIDE")

            self.setStrokeColor(colors.HexColor("#cbd5e1"))
            self.setLineWidth(0.5)
            self.line(54, 11 * inch - 46, 8.5 * inch - 54, 11 * inch - 46)

        # Footer
        self.setStrokeColor(colors.HexColor("#cbd5e1"))
        self.setLineWidth(0.5)
        self.line(54, 45, 8.5 * inch - 54, 45)

        self.setFont("Helvetica", 8)
        self.setFillColor(colors.HexColor("#64748b"))
        self.drawString(54, 32, "Big Data Engineering Laboratory - Comprehensive Project Documentation")
        page_str = f"Page {self._pageNumber} of {page_count}"
        self.drawRightString(8.5 * inch - 54, 32, page_str)

        self.restoreState()


def build_pdf(filename="MovieLens_Big_Data_Platform_Documentation.pdf"):
    doc = SimpleDocTemplate(
        filename,
        pagesize=letter,
        leftMargin=54,
        rightMargin=54,
        topMargin=54,
        bottomMargin=54
    )

    styles = getSampleStyleSheet()

    # Custom typography
    title_style = ParagraphStyle(
        'DocTitle',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=22,
        leading=26,
        textColor=colors.HexColor('#0f172a'),
        spaceAfter=6
    )

    subtitle_style = ParagraphStyle(
        'DocSubtitle',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=11,
        leading=15,
        textColor=colors.HexColor('#475569'),
        spaceAfter=14
    )

    h1_style = ParagraphStyle(
        'Heading1Custom',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=14,
        leading=18,
        textColor=colors.HexColor('#0f172a'),
        spaceBefore=14,
        spaceAfter=8,
        keepWithNext=True
    )

    h2_style = ParagraphStyle(
        'Heading2Custom',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=11,
        leading=15,
        textColor=colors.HexColor('#0284c7'),
        spaceBefore=10,
        spaceAfter=4,
        keepWithNext=True
    )

    body_style = ParagraphStyle(
        'BodyCustom',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=9,
        leading=13,
        textColor=colors.HexColor('#334155'),
        spaceAfter=6
    )

    code_style = ParagraphStyle(
        'CodeCustom',
        parent=styles['Normal'],
        fontName='Courier',
        fontSize=8,
        leading=11,
        textColor=colors.HexColor('#0f172a'),
        backColor=colors.HexColor('#f1f5f9'),
        borderPadding=4,
        spaceAfter=6
    )

    bullet_style = ParagraphStyle(
        'BulletCustom',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=8.5,
        leading=12,
        textColor=colors.HexColor('#334155'),
        leftIndent=12,
        spaceAfter=3
    )

    table_header_style = ParagraphStyle(
        'TableHeader',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=8.5,
        leading=11,
        textColor=colors.white
    )

    table_cell_style = ParagraphStyle(
        'TableCell',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=8,
        leading=11,
        textColor=colors.HexColor('#1e293b')
    )

    table_cell_bold = ParagraphStyle(
        'TableCellBold',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=8,
        leading=11,
        textColor=colors.HexColor('#0f172a')
    )

    q_style = ParagraphStyle(
        'VivaQ',
        parent=styles['Normal'],
        fontName='Helvetica-Bold',
        fontSize=9,
        leading=12,
        textColor=colors.HexColor('#0369a1'),
        spaceBefore=6,
        spaceAfter=2,
        keepWithNext=True
    )

    ans_style = ParagraphStyle(
        'VivaAns',
        parent=styles['Normal'],
        fontName='Helvetica',
        fontSize=8.5,
        leading=12,
        textColor=colors.HexColor('#334155'),
        spaceAfter=6
    )

    story = []

    # Title & Metadata
    story.append(Spacer(1, 10))
    story.append(Paragraph("MovieLens Big Data Engineering Platform", title_style))
    story.append(Paragraph("Complete Technical Documentation, Syllabus Architecture Mapping & Professor Presentation Guide", subtitle_style))
    
    # Meta card table
    meta_data = [
        [
            Paragraph("<b>Domain:</b> Distributed Big Data & Machine Learning", table_cell_style),
            Paragraph("<b>Ecosystem:</b> Spark, Hadoop, Hive, Pig, HBase, MongoDB", table_cell_style)
        ],
        [
            Paragraph("<b>Dataset:</b> MovieLens 100k (Ratings, Movies, Tags)", table_cell_style),
            Paragraph("<b>Course Coverage:</b> Units 1, 2, 3, 4, 5 Complete Implementation", table_cell_style)
        ]
    ]
    meta_table = Table(meta_data, colWidths=[250, 254])
    meta_table.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,-1), colors.HexColor('#f8fafc')),
        ('BOX', (0,0), (-1,-1), 0.5, colors.HexColor('#cbd5e1')),
        ('INNERGRID', (0,0), (-1,-1), 0.5, colors.HexColor('#e2e8f0')),
        ('TOPPADDING', (0,0), (-1,-1), 5),
        ('BOTTOMPADDING', (0,0), (-1,-1), 5),
        ('LEFTPADDING', (0,0), (-1,-1), 8),
        ('RIGHTPADDING', (0,0), (-1,-1), 8),
    ]))
    story.append(meta_table)
    story.append(Spacer(1, 12))

    # SECTION 1
    story.append(Paragraph("1. What Happens When You Click 'Run Pipeline' in the UI?", h1_style))
    story.append(Paragraph(
        "When you click the blue <b>'Run Pipeline'</b> button on the web dashboard (<code>http://localhost:8000</code>), "
        "an asynchronous distributed processing workflow is executed across multiple architectural tiers:",
        body_style
    ))

    pipeline_steps = [
        ("Step 1: UI Trigger & State Lock", "The web browser issues an asynchronous HTTP POST request to <code>/api/run</code>. The button is automatically disabled and changes status to an amber badge: <i>'Executing Distributed Batch Pipeline...'</i> to prevent duplicate concurrent runs."),
        ("Step 2: Backend Dispatch (server.py)", "The embedded Python HTTP server catches the endpoint in <code>run_pipeline()</code> and launches a subprocess invoking <code>run_analysis.py</code> under the PySpark environment."),
        ("Step 3: Spark Session & Ingestion", "Apache Spark initializes a local distributed cluster context (<code>local[*]</code>), automatically utilizing all CPU cores. It reads <code>movies.csv</code>, <code>ratings.csv</code>, and <code>tags.csv</code> into distributed Spark DataFrames and registers in-memory temporary relational views."),
        ("Step 4: Catalyst Optimizer Execution", "Spark's Catalyst Optimizer parses the 13 analytical SQL queries, performs logical optimization, predicate pushdown, and executes the physical Directed Acyclic Graph (DAG) across parallel partitions."),
        ("Step 5: Output Generation & Data Mart Refresh", "Computed aggregation rows, anti-joins (identifying unrated and untagged movies), and user engagement metrics are streamed to disk, refreshing all 13 CSV files in the <code>output/</code> directory."),
        ("Step 6: Completion & Real-Time Sync", "The server responds with an HTTP 200 JSON payload (<code>{'status': 'success'}</code>). The UI catches the response, re-enables the button, and updates the cluster status badge to an emerald confirmation: <i>'Cluster: Pipeline Completed Successfully'</i>.")
    ]

    for title, desc in pipeline_steps:
        story.append(Paragraph(f"• <b>{title}</b>: {desc}", bullet_style))

    story.append(Spacer(1, 10))

    # SECTION 2
    story.append(Paragraph("2. Syllabus Mapping: Which Concept Was Used, Where, and Why", h1_style))
    story.append(Paragraph(
        "Every theoretical unit in the syllabus has been implemented with functional production code without changing original inputs or outputs:",
        body_style
    ))

    syllabus_table_data = [
        [
            Paragraph("Syllabus Unit", table_header_style),
            Paragraph("Core Concept", table_header_style),
            Paragraph("Implementation File", table_header_style),
            Paragraph("Why It Is Used / Engineering Purpose", table_header_style)
        ],
        [
            Paragraph("<b>Unit 1:<br/>Big Data & 4Vs</b>", table_cell_bold),
            Paragraph("Classification of Data & Veracity Auditing", table_cell_style),
            Paragraph("<code>run_analysis.py</code><br/>Queries 4, 5, 8, 9, 10", table_cell_style),
            Paragraph("Demonstrates structured (CSV), semi-structured (JSON), and unstructured (tags). Implements veracity audit queries isolating catalog anomalies (unrated titles, tagless movies, bot users).", table_cell_style)
        ],
        [
            Paragraph("<b>Unit 2:<br/>NoSQL Databases</b>", table_cell_bold),
            Paragraph("Document Store & Wide-Column Store", table_cell_style),
            Paragraph("<code>scripts/nosql_modeling.py</code><br/><code>nosql_mongodb_documents.json</code>", table_cell_style),
            Paragraph("Eliminates multi-table RDBMS joins by denormalizing movie records into nested MongoDB JSON documents and defining HBase column families (info, metrics, metadata).", table_cell_style)
        ],
        [
            Paragraph("<b>Unit 3:<br/>Hadoop & YARN</b>", table_cell_bold),
            Paragraph("HDFS Storage, Splits & YARN Allocation", table_cell_style),
            Paragraph("<code>scripts/hdfs_sqoop_workflow.sh</code>", table_cell_style),
            Paragraph("Configures physical storage into 128 MB blocks with 3x replication factor. Manages compute memory/vCores via YARN ResourceManager and NodeManagers.", table_cell_style)
        ],
        [
            Paragraph("<b>Unit 4:<br/>HDFS, Sqoop, Hive, Pig & HBase</b>", table_cell_bold),
            Paragraph("Sqoop ETL, HiveQL Windowing, Pig Latin Dataflows", table_cell_style),
            Paragraph("<code>scripts/hive_analysis.hql</code><br/><code>scripts/pig_analysis.pig</code><br/><code>scripts/hbase_setup.sh</code>", table_cell_style),
            Paragraph("• Sqoop: Ingests relational tables into HDFS.<br/>• Hive: External tables & DENSE_RANK() OVER() analytics.<br/>• Pig: Step-by-step procedural dataflow.<br/>• HBase: Sub-millisecond key-value lookups.", table_cell_style)
        ],
        [
            Paragraph("<b>Unit 5:<br/>Spark & MLlib</b>", table_cell_bold),
            Paragraph("RDD Transformations, Catalyst Optimizer, ALS ML", table_cell_style),
            Paragraph("<code>scripts/spark_rdd_analysis.py</code><br/><code>scripts/mllib_recommender.py</code><br/><code>run_analysis.py</code>", table_cell_style),
            Paragraph("• Spark RDDs: Lazy transformations (map, reduceByKey) & eager actions (count, take).<br/>• Spark SQL: Distributed DataFrame analytics.<br/>• Spark MLlib: Alternating Least Squares (ALS) matrix factorization recommendations.", table_cell_style)
        ]
    ]

    s_table = Table(syllabus_table_data, colWidths=[65, 110, 140, 189])
    s_table.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,0), colors.HexColor('#0284c7')),
        ('ALIGN', (0,0), (-1,-1), 'LEFT'),
        ('VALIGN', (0,0), (-1,-1), 'TOP'),
        ('GRID', (0,0), (-1,-1), 0.5, colors.HexColor('#cbd5e1')),
        ('TOPPADDING', (0,0), (-1,-1), 5),
        ('BOTTOMPADDING', (0,0), (-1,-1), 5),
        ('LEFTPADDING', (0,0), (-1,-1), 5),
        ('RIGHTPADDING', (0,0), (-1,-1), 5),
        ('ROWBACKGROUNDS', (0,1), (-1,-1), [colors.white, colors.HexColor('#f8fafc')])
    ]))
    story.append(s_table)
    story.append(Spacer(1, 10))

    # SECTION 3
    story.append(Paragraph("3. End-to-End System Architecture", h1_style))
    story.append(Paragraph(
        "The project follows a modern Lambda-inspired big data architecture separating batch computation from real-time presentation:",
        body_style
    ))

    arch_box = [
        [Paragraph("<b>1. Ingestion Layer:</b> Apache Sqoop bulk-imports transaction logs from enterprise RDBMS into HDFS with 3x replication.", table_cell_style)],
        [Paragraph("<b>2. Distributed Storage Layer:</b> HDFS stores 128 MB blocks; Hive external tables map schema metadata without locking files.", table_cell_style)],
        [Paragraph("<b>3. In-Memory Processing Layer:</b> Apache Spark (Catalyst Optimizer & DAG Engine) computes 13 analytical queries up to 100x faster than MapReduce.", table_cell_style)],
        [Paragraph("<b>4. Machine Learning Layer:</b> Spark MLlib Alternating Least Squares (ALS) decomposes the User-Item matrix to predict personalized ratings.", table_cell_style)],
        [Paragraph("<b>5. Serving & NoSQL Layer:</b> Relational tables are denormalized into MongoDB JSON documents and HBase Column Families for low-latency lookups.", table_cell_style)],
        [Paragraph("<b>6. Presentation Layer:</b> Standalone Python HTTP API serves an interactive white-theme executive dashboard with real-time analytics.", table_cell_style)]
    ]
    arch_table = Table(arch_box, colWidths=[504])
    arch_table.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,-1), colors.HexColor('#f1f5f9')),
        ('BOX', (0,0), (-1,-1), 0.5, colors.HexColor('#94a3b8')),
        ('INNERGRID', (0,0), (-1,-1), 0.5, colors.HexColor('#e2e8f0')),
        ('TOPPADDING', (0,0), (-1,-1), 4),
        ('BOTTOMPADDING', (0,0), (-1,-1), 4),
        ('LEFTPADDING', (0,0), (-1,-1), 8),
        ('RIGHTPADDING', (0,0), (-1,-1), 8),
    ]))
    story.append(arch_table)
    story.append(Spacer(1, 10))

    # Page Break for clean presentation section
    story.append(PageBreak())

    # SECTION 4
    story.append(Paragraph("4. Why This Project Is Useful (Industry Relevance)", h1_style))
    story.append(Paragraph(
        "Modern media platforms like Netflix, Spotify, and Amazon Prime handle millions of user interactions every second. "
        "This project solves three critical enterprise challenges:",
        body_style
    ))
    
    use_cases = [
        ("Eliminating RDBMS Query Bottlenecks", "In an RDBMS, joining millions of ratings with movie and user tables causes table locks, high disk I/O, and service degradation. By utilizing Apache Spark's in-memory distributed DataFrames, aggregations are executed in parallel across worker nodes without database locking."),
        ("Automated Quality & Veracity Auditing", "Real-world catalogs contain 'dark spots' (movies with no user reviews or tags) and bot activities (accounts that generate tags without viewing or rating). The platform's veracity queries (Queries 4, 5, 8, 9, 10) automatically audit and clean catalog integrity."),
        ("Hyper-Personalized Recommendation (AI Engine)", "Users suffer from decision fatigue when browsing catalogs of 10,000+ titles. Spark MLlib's ALS collaborative filtering model learns latent user preferences to predict ratings for unseen movies, directly increasing user retention.")
    ]
    for title, desc in use_cases:
        story.append(Paragraph(f"• <b>{title}:</b> {desc}", bullet_style))

    story.append(Spacer(1, 10))

    # SECTION 5
    story.append(Paragraph("5. How to Present to Your Professor (Live Demo & Defense)", h1_style))
    
    story.append(Paragraph("A. 2-Minute Presentation Script", h2_style))
    speech_text = (
        "<i>\"Good morning, Professor. Today I am presenting our Big Data Engineering Platform built on the MovieLens dataset. "
        "In modern entertainment platforms like Netflix, user interactions create massive volumes of heterogeneous data that overwhelm traditional databases. "
        "Our project implements an end-to-end distributed pipeline mapping across all 5 units of our syllabus: "
        "from HDFS distributed storage and Sqoop ingestion, to data warehousing with Hive and Pig, and distributed in-memory computing with Apache Spark. "
        "We also implemented Spark MLlib's Alternating Least Squares (ALS) recommendation engine and modeled NoSQL document and column-family schemas in MongoDB and HBase. "
        "Let me now demonstrate our live analytics dashboard.\"</i>"
    )
    story.append(Paragraph(speech_text, body_style))
    story.append(Spacer(1, 6))

    story.append(Paragraph("B. Step-by-Step Live Demo Strategy", h2_style))
    demo_steps = [
        "1. Launch Server: Run 'python server.py' and open http://localhost:8000 in your browser.",
        "2. Overview Tab: Point out the 100,836 ratings, 22-year rating volume trajectory, and score distribution charts.",
        "3. AI Recommendation Engine Tab: Switch between User 1 and User 414 to show personalized ALS movie predictions.",
        "4. User Behavior & Data Quality Tab: Highlight the Unit 1 Veracity audit showing unrated movies and tag-only users.",
        "5. Data Marts & NoSQL Export Tab: Show the 13 generated CSV files, MongoDB JSON documents, and HBase DDL script.",
        "6. Click 'Run Pipeline': Click the blue button at the top right to demonstrate live distributed batch execution via Spark."
    ]
    for step in demo_steps:
        story.append(Paragraph(step, bullet_style))

    story.append(Spacer(1, 8))

    story.append(Paragraph("C. Top 10 Viva Questions with Answers", h2_style))

    viva_qa = [
        ("Q1: Why did you choose Apache Spark over traditional Hadoop MapReduce?",
         "Hadoop MapReduce writes intermediate state to physical disk after every map phase, causing severe I/O bottlenecks. Spark keeps Resilient Distributed Datasets (RDDs) in RAM across stages and optimizes the execution plan via its Catalyst DAG engine, executing queries up to 100x faster."),
        
        ("Q2: What is the 4V model and how does your project address each V?",
         "Volume (100k+ interactions processed in parallel partitions), Velocity (batch pipeline triggered on demand via the UI with streaming support), Variety (structured CSVs, semi-structured MongoDB JSON, unstructured tags), and Veracity (audit queries isolating unrated movies and inactive users)."),
        
        ("Q3: How does Spark MLlib's ALS recommendation algorithm work?",
         "Alternating Least Squares (ALS) is a matrix factorization collaborative filtering technique. It factors the sparse User-Item rating matrix R into two low-rank dense matrices: User matrix U and Item matrix V (R approx U * V^T). By alternately fixing one matrix and solving for the other, it learns latent user preferences to predict unseen movie ratings."),
        
        ("Q4: Why do we need NoSQL (MongoDB/HBase) if we already have Spark SQL?",
         "Spark SQL is an analytical query engine (OLAP), not a high-concurrency transactional storage system (OLTP). Serving millions of concurrent web users directly from Spark causes resource exhaustion. We export Spark's aggregated results into MongoDB for document retrieval and HBase for sub-millisecond point lookups."),
        
        ("Q5: What is the difference between an RDD Transformation and an RDD Action?",
         "Transformations (map, filter, reduceByKey) are lazy—they only construct the Directed Acyclic Graph (DAG) without executing it. Actions (count, collect, take) trigger the physical execution across worker nodes and return results to the driver program."),
        
        ("Q6: What is the purpose of Apache Sqoop in big data architectures?",
         "Sqoop (SQL-to-Hadoop) provides high-throughput bulk data transfers between relational database management systems (like MySQL/PostgreSQL) and distributed storage systems like HDFS or Hive."),
        
        ("Q7: In Hive, what is the difference between Internal and External tables?",
         "In Managed/Internal tables, Hive manages both the table schema and the underlying data files in HDFS; dropping the table deletes both. In External tables (used in our scripts/hive_analysis.hql), Hive only manages the metadata; dropping the table leaves the underlying HDFS data untouched."),
        
        ("Q8: What role does YARN play in Hadoop?",
         "YARN (Yet Another Resource Negotiator) is Hadoop's cluster resource manager. It decouples resource scheduling from processing, using a centralized ResourceManager and per-node NodeManagers so that Spark, MapReduce, and Hive can dynamically share cluster resources."),
        
        ("Q9: What is the relation between HDFS Block Size and Input Splits?",
         "An HDFS block (e.g. 128 MB) is the physical unit of disk storage with 3x replication. An Input Split is a logical slice of data defined by the computation engine. Aligning 1 Input Split to 1 HDFS block achieves Data Locality, allowing computation to execute on the physical node where the data block resides."),
        
        ("Q10: How does Apache Pig differ from Apache Hive?",
         "Apache Hive uses HiveQL—a declarative SQL-like language designed for data analysts running warehouse queries. Apache Pig uses Pig Latin—a procedural dataflow language designed for developers to build multi-step ETL pipelines using step-by-step transformations.")
    ]

    for q, a in viva_qa:
        story.append(Paragraph(q, q_style))
        story.append(Paragraph(f"<b>Answer:</b> {a}", ans_style))

    story.append(Spacer(1, 10))

    # SECTION 6
    story.append(Paragraph("6. Project File Inventory & Execution Commands", h1_style))
    
    file_inventory = [
        [Paragraph("File / Path", table_header_style), Paragraph("Component & Purpose", table_header_style), Paragraph("Execution Command", table_header_style)],
        [Paragraph("<code>server.py</code>", table_cell_bold), Paragraph("Web Application HTTP server & REST API", table_cell_style), Paragraph("<code>python server.py</code>", table_cell_style)],
        [Paragraph("<code>run_analysis.py</code>", table_cell_bold), Paragraph("Master Spark SQL engine (13 queries)", table_cell_style), Paragraph("<code>python run_analysis.py</code>", table_cell_style)],
        [Paragraph("<code>scripts/mllib_recommender.py</code>", table_cell_bold), Paragraph("Spark MLlib Collaborative Filtering (ALS)", table_cell_style), Paragraph("<code>python scripts/mllib_recommender.py</code>", table_cell_style)],
        [Paragraph("<code>scripts/spark_rdd_analysis.py</code>", table_cell_bold), Paragraph("Spark Core functional RDD transformations", table_cell_style), Paragraph("<code>python scripts/spark_rdd_analysis.py</code>", table_cell_style)],
        [Paragraph("<code>scripts/nosql_modeling.py</code>", table_cell_bold), Paragraph("MongoDB JSON & HBase DDL generator", table_cell_style), Paragraph("<code>python scripts/nosql_modeling.py</code>", table_cell_style)],
        [Paragraph("<code>web/index.html</code>", table_cell_bold), Paragraph("Professional white-theme executive UI", table_cell_style), Paragraph("Opens automatically on server launch", table_cell_style)]
    ]
    f_table = Table(file_inventory, colWidths=[140, 214, 150])
    f_table.setStyle(TableStyle([
        ('BACKGROUND', (0,0), (-1,0), colors.HexColor('#0f172a')),
        ('ALIGN', (0,0), (-1,-1), 'LEFT'),
        ('VALIGN', (0,0), (-1,-1), 'MIDDLE'),
        ('GRID', (0,0), (-1,-1), 0.5, colors.HexColor('#cbd5e1')),
        ('TOPPADDING', (0,0), (-1,-1), 4),
        ('BOTTOMPADDING', (0,0), (-1,-1), 4),
        ('LEFTPADDING', (0,0), (-1,-1), 5),
        ('RIGHTPADDING', (0,0), (-1,-1), 5),
        ('ROWBACKGROUNDS', (0,1), (-1,-1), [colors.white, colors.HexColor('#f8fafc')])
    ]))
    story.append(f_table)

    doc.build(story, canvasmaker=NumberedCanvas)
    print(f"Successfully generated PDF at: {filename}")

if __name__ == "__main__":
    out_path = sys.argv[1] if len(sys.argv) > 1 else "MovieLens_Big_Data_Platform_Documentation.pdf"
    build_pdf(out_path)
