"""Column layout of ``standardised.tsv.gz``.

Kept free of imports (beyond the standard library) so the API can read it without
importing the munge worker and its dependencies."""

OUTPUT_COLUMNS = ["SNP_ID", "Chromosome", "Position", "Effect_allele", "Non-effect_allele",
                  "Beta", "SE", "P-value", "Effect_AF", "Imp_Quality", "N_CAS", "N_CON", "RSID"]
