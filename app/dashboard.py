
import streamlit as st

from psycopg.rows import dict_row

from pipelines.gold.load import get_connection


def render_dashboard():
    """Display investigation analytics from PostgreSQL."""

    st.subheader("Investigation Overview")

    try:

        # Connect to the PostgreSQL Gold layer
        with get_connection() as connection:

            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                # Retrieve investigation status counts
                cursor.execute("""
                    SELECT status, COUNT(*) AS total
                    FROM investigation_gold
                    GROUP BY status;
                """)

                results = cursor.fetchall()

                counts = {
                    row["status"]: row["total"]
                    for row in results
                }

                # Retrieve recent investigation records
                cursor.execute("""
                    SELECT
                        incident_id::text AS "Incident ID",
                        repository_url AS "Repository",
                        status AS "Status",
                        repair_tested AS "Tested",
                        processed_at AS "Processed At"
                    FROM investigation_gold
                    ORDER BY processed_at DESC
                    LIMIT 100;
                """)

                records = cursor.fetchall()

        # Calculate investigation metrics
        total = sum(counts.values())

        applied = counts.get("applied", 0)

        rejected = counts.get("rejected", 0)

        diagnosis_only = counts.get("diagnosis_only", 0)

        pending = counts.get("pending", 0)

        # Display dashboard metrics
        c1, c2, c3, c4, c5 = st.columns(5)

        c1.metric(
            "Investigations",
            total
        )

        c2.metric(
            "Applied",
            applied
        )

        c3.metric(
            "Rejected",
            rejected
        )

        c4.metric(
            "Pending Review",
            pending
        )

        c5.metric(
            "Diagnosis Only",
            diagnosis_only
        )

        st.caption(
            "Applied repairs are local source copies, "
            "not necessarily tested fixes."
        )

        # Display PostgreSQL investigation records
        with st.expander("View Gold-Layer Records"):

            if records:

                st.dataframe(
                    records,
                    hide_index=True
                )

            else:

                st.info(
                    "No investigation records are available."
                )

    except Exception:

        # Preserve Streamlit functionality if PostgreSQL is unavailable
        st.warning(
            "Gold-layer dashboard is temporarily unavailable."
        )
