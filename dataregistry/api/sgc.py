import json
import logging
import os

import fastapi
import pandas as pd
import io
import smart_open
from typing import Dict, List, Optional, Tuple
from fastapi import BackgroundTasks, UploadFile, Body, Form, Depends, Header, Query
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel
from starlette.requests import Request
from streaming_form_data import StreamingFormDataParser
from streaming_form_data.targets import  S3Target

import httpx
import boto3
from botocore.exceptions import ClientError
from sqlalchemy.exc import IntegrityError

from dataregistry.api import file_utils, s3, query, sgc_forest
from dataregistry.api.db import DataRegistryReadWriteDB
from dataregistry.api.model import SGCPhenotype, SGCCohort, SGCCohortFile, SGCCasesControlsMetadata, SGCCoOccurrenceMetadata, SGCPhenotypeCaseTotals, SGCPhenotypeCaseCountsBySex, User, NewUserRequest, SGCGWASFile, SGCGWASCohort, SGCGWASValidationJob, SGCGWASPlotResult, SGCMAResult, SGCMungeResult, MAIgnoreEntry, MAIgnoreCreateRequest, SGCLiftoverJob, MARunRequest
from dataregistry.api.api import get_current_user
from dataregistry.api.user_service_auth import auth_failure_exception

logger = logging.getLogger(__name__)

router = fastapi.APIRouter()
engine = DataRegistryReadWriteDB().get_engine()


class GzipS3Target(S3Target):
    def __init__(self, path, mode='wb', transport_params=None):
        super().__init__(path, mode, transport_params)

    def on_start(self):
        self._fd = smart_open.open(
            self._file_path,
            self._mode,
            compression='disable',
            transport_params=self._transport_params,
        )

USER_SERVICE_URL = os.getenv('USER_SERVICE_URL', 'https://users.kpndataregistry.org')
UPLOADER_TOKEN = os.getenv('SGC_UPLOADER_TOKEN')
REVIEWER_TOKEN = os.getenv('SGC_REVIEWER_TOKEN')

def check_review_permissions(user: User):
    return user.permissions and "sgc-review-data" in user.permissions


def check_ma_read_permissions(user: User):
    """Read access to meta-analysis results (list, plots, summary, top loci).
    Downloading the full meta.tsv.gz stays sgc-review-data-only. sgc-review-data
    is deliberately a superset so reviewers keep working even before
    sgc-review-ma is attached to their role in the user service."""
    return user.permissions and ("sgc-review-ma" in user.permissions
                                 or "sgc-review-data" in user.permissions)


def check_add_user_permissions(user: User):
    return user.permissions and "sgc-add-user" in user.permissions


def get_valid_phenotype_codes() -> set:
    """Get set of valid phenotype codes from the database."""
    phenotypes = query.get_sgc_phenotypes(engine)
    return {phenotype.phenotype_code for phenotype in phenotypes}

async def get_sgc_user(authorization: Optional[str] = Header(None)):
    if not authorization:
        raise fastapi.HTTPException(status_code=401, detail='Authorization header required')
    
    schema, _, token = authorization.partition(' ')
    if schema.lower() != 'bearer' or not token:
        raise fastapi.HTTPException(status_code=401, detail='Bearer token required')
    
    sgc_user_group = os.getenv('SGC_USER_GROUP', 'sgc')
    
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{USER_SERVICE_URL}/api/auth/verify/",
                params={"group": sgc_user_group},
                headers={"Authorization": f"Bearer {token}"}
            )
            if response.status_code == 200:
                user_data = response.json()
                user = user_data.get('user')
                return User(
                    id=user.get('id'),
                    user_name=user.get('username'),
                    email=user.get('email'),
                    roles=user.get('roles', []),
                    permissions=user.get('permissions', [])
                )
            else:
                raise auth_failure_exception(response)
    except httpx.RequestError:
        raise fastapi.HTTPException(status_code=503, detail='User service unavailable')


class SGCCasesControlsMapping(BaseModel):
    phenotype_column: str
    cases_column: str
    controls_column: str
    breakdown_column: Optional[str] = None


class SGCCoOccurrenceMapping(BaseModel):
    phenotype1_column: str
    phenotype2_column: str
    num_individuals_column: str


def normalize_suppressed_values(series: pd.Series) -> pd.Series:
    """Convert suppressed values like '<5', '<10', '< 5' to 0 for validation and calculations.
    
    This handles privacy-preserving representations where exact small counts cannot be reported.
    
    Args:
        series: pandas Series with potential suppressed values
        
    Returns:
        Series with suppressed values replaced by 0
    """
    def convert_value(val):
        if pd.isna(val):
            return val
        
        # Convert to string and strip whitespace
        val_str = str(val).strip()
        
        # Check if it matches pattern like '<5', '<10', '< 5', etc.
        if val_str.startswith('<'):
            # It's a suppressed value, return 0
            return 0
        
        # Otherwise return original value
        return val
    
    return series.apply(convert_value)


def validate_sgc_cases_controls(df: pd.DataFrame, header_mapping: Dict[str, str]) -> Tuple[Optional[str], Optional[str]]:
    """Validate SGC cases/controls data.
    
    Returns:
        Tuple of (errors, warnings) where each can be None or a string with messages
    """
    required_cols = [header_mapping['phenotype'],
                    header_mapping['cases'],
                    header_mapping['controls']]
    
    # Add breakdown column to required list only if it's provided in mapping
    if 'breakdown' in header_mapping and header_mapping['breakdown']:
        required_cols.append(header_mapping['breakdown'])
    
    # Check required columns exist
    missing_cols = [col for col in required_cols if col not in df.columns]
    if missing_cols:
        return f"Missing required columns: {missing_cols}", None
    
    phenotype_col = header_mapping['phenotype']
    cases_col = header_mapping['cases']
    controls_col = header_mapping['controls']
    breakdown_col = header_mapping.get('breakdown')
    
    errors = []
    warnings = []
    
    # Normalize suppressed values (e.g., '<5', '<10') to 0
    df[cases_col] = normalize_suppressed_values(df[cases_col])
    df[controls_col] = normalize_suppressed_values(df[controls_col])
    
    # Check phenotype column
    if df[phenotype_col].isna().any():
        errors.append(f"Column '{phenotype_col}' contains empty values")
    
    # Validate phenotype codes against database
    valid_phenotype_codes = get_valid_phenotype_codes()
    invalid_phenotypes = []
    for phenotype in df[phenotype_col].dropna():
        if phenotype not in valid_phenotype_codes:
            invalid_phenotypes.append(phenotype)
    
    if invalid_phenotypes:
        error_msg = f"Invalid phenotype codes: {invalid_phenotypes}"
        errors.append(error_msg)
    
    # Check for duplicate phenotypes
    duplicates = df[phenotype_col].value_counts()
    duplicates = duplicates[duplicates > 1]
    if not duplicates.empty:
        dup_list = duplicates.index.tolist()[:5]  # Show first 5
        error_msg = f"Duplicate phenotypes found: {dup_list}"
        if len(duplicates) > 5:
            error_msg += f" (and {len(duplicates) - 5} more)"
        errors.append(error_msg)
    
    # Validate cases column (non-negative integers, allowing 0 for suppressed values)
    if df[cases_col].isna().any():
        errors.append(f"Column '{cases_col}' contains empty values")
    else:
        try:
            cases_numeric = pd.to_numeric(df[cases_col], errors='coerce')
            if cases_numeric.isna().any():
                errors.append(f"Column '{cases_col}' contains non-numeric values")
            elif (cases_numeric < 0).any():
                errors.append(f"Column '{cases_col}' must contain only non-negative integers")
            elif not cases_numeric.equals(cases_numeric.astype(int)):
                errors.append(f"Column '{cases_col}' must contain integers, not decimals")
        except Exception:
            errors.append(f"Column '{cases_col}' validation failed")
    
    # Validate controls column (non-negative integers, allowing 0 for suppressed values)
    if df[controls_col].isna().any():
        errors.append(f"Column '{controls_col}' contains empty values")
    else:
        try:
            controls_numeric = pd.to_numeric(df[controls_col], errors='coerce')
            if controls_numeric.isna().any():
                errors.append(f"Column '{controls_col}' contains non-numeric values")
            elif (controls_numeric < 0).any():
                errors.append(f"Column '{controls_col}' must contain only non-negative integers")
            elif not controls_numeric.equals(controls_numeric.astype(int)):
                errors.append(f"Column '{controls_col}' must contain integers, not decimals")
        except Exception:
            errors.append(f"Column '{controls_col}' validation failed")
    
    # Validate breakdown column if present
    if breakdown_col and breakdown_col in df.columns:
        for idx, row in df.iterrows():
            phenotype = row[phenotype_col]
            cases_value = row[cases_col]
            breakdown_value = row[breakdown_col]
            
            # Skip if breakdown is empty/NaN (it's optional)
            if pd.isna(breakdown_value) or str(breakdown_value).strip() == '':
                continue
            
            # Skip if cases is not a valid number
            try:
                cases_count = int(pd.to_numeric(cases_value))
            except (ValueError, TypeError):
                continue  # Already caught by cases column validation
            
            # Parse breakdown format: code:number pairs separated by semicolons
            # Example: B361:12;B35:5
            breakdown_str = str(breakdown_value).strip()
            pairs = breakdown_str.split(';')
            
            breakdown_total = 0
            invalid_format = False
            
            for pair in pairs:
                pair = pair.strip()
                if not pair:
                    continue
                    
                if ':' not in pair:
                    errors.append(f"Phenotype '{phenotype}' has invalid breakdown format: '{breakdown_str}'. Expected format: 'CODE1:NUM1;CODE2:NUM2'")
                    invalid_format = True
                    break
                
                parts = pair.split(':')
                if len(parts) != 2:
                    errors.append(f"Phenotype '{phenotype}' has invalid breakdown format: '{breakdown_str}'. Expected format: 'CODE1:NUM1;CODE2:NUM2'")
                    invalid_format = True
                    break
                
                code, count_str = parts
                code = code.strip()
                count_str = count_str.strip()
                
                if not code:
                    errors.append(f"Phenotype '{phenotype}' has empty code in breakdown: '{breakdown_str}'")
                    invalid_format = True
                    break
                
                # Handle suppressed values in breakdown (e.g., '<5', '<10')
                if count_str.startswith('<'):
                    count = 0  # Treat suppressed values as 0
                else:
                    try:
                        count = int(count_str)
                        if count < 0:
                            errors.append(f"Phenotype '{phenotype}' has negative count in breakdown for code '{code}': {count}")
                            invalid_format = True
                            break
                    except ValueError:
                        errors.append(f"Phenotype '{phenotype}' has non-numeric count in breakdown for code '{code}': '{count_str}'")
                        invalid_format = True
                        break
                
                # Check that individual code count doesn't exceed total cases
                if count > cases_count:
                    errors.append(f"Phenotype '{phenotype}' breakdown code '{code}' has count {count} which exceeds total cases {cases_count}")
                    invalid_format = True
                    break
                
                breakdown_total += count
            
            # Only check total if format was valid
            if not invalid_format and breakdown_total > 0:
                # Warning if breakdown total is less than cases
                if breakdown_total < cases_count:
                    warnings.append(f"Phenotype '{phenotype}' breakdown total ({breakdown_total}) is less than cases total ({cases_count})")
    
    error_str = "; ".join(errors) if errors else None
    warning_str = "; ".join(warnings) if warnings else None
    
    return error_str, warning_str


def validate_sgc_co_occurrence(df: pd.DataFrame, header_mapping: Dict[str, str]) -> Optional[str]:
    required_cols = [header_mapping['phenotype1'],
                    header_mapping['phenotype2'],
                    header_mapping['cooccurrence_count']]
    
    # Check required columns exist
    missing_cols = [col for col in required_cols if col not in df.columns]
    if missing_cols:
        return f"Missing required columns: {missing_cols}"
    
    phenotype1_col = header_mapping['phenotype1']
    phenotype2_col = header_mapping['phenotype2']
    num_individuals_col = header_mapping['cooccurrence_count']
    
    errors = []
    
    # Normalize suppressed values (e.g., '<5', '<10') to 0
    df[num_individuals_col] = normalize_suppressed_values(df[num_individuals_col])
    
    # Check phenotype1 column
    if df[phenotype1_col].isna().any():
        errors.append(f"Column '{phenotype1_col}' contains empty values")
    
    # Check phenotype2 column
    if df[phenotype2_col].isna().any():
        errors.append(f"Column '{phenotype2_col}' contains empty values")
    
    # Validate phenotype codes against database
    valid_phenotype_codes = get_valid_phenotype_codes()
    
    # Validate phenotype1 codes
    invalid_phenotypes1 = []
    for phenotype in df[phenotype1_col].dropna():
        if phenotype not in valid_phenotype_codes:
            invalid_phenotypes1.append(phenotype)
    
    if invalid_phenotypes1:
        error_msg = f"Invalid phenotype codes in {phenotype1_col}: {invalid_phenotypes1}"
        errors.append(error_msg)
    
    # Validate phenotype2 codes
    invalid_phenotypes2 = []
    for phenotype in df[phenotype2_col].dropna():
        if phenotype not in valid_phenotype_codes:
            invalid_phenotypes2.append(phenotype)
    
    if invalid_phenotypes2:
        error_msg = f"Invalid phenotype codes in {phenotype2_col}: {invalid_phenotypes2}"
        errors.append(error_msg)
    
    # Check for duplicate phenotype pairs
    df_pairs = df[[phenotype1_col, phenotype2_col]].copy()
    # Create a standardized pair representation (sorted order to catch A,B and B,A as duplicates)
    df_pairs['pair'] = df_pairs.apply(lambda row: tuple(sorted([row[phenotype1_col], row[phenotype2_col]])), axis=1)
    duplicates = df_pairs['pair'].value_counts()
    duplicates = duplicates[duplicates > 1]
    if not duplicates.empty:
        dup_list = [f"({pair[0]}, {pair[1]})" for pair in duplicates.index.tolist()[:5]]
        error_msg = f"Duplicate phenotype pairs found: {dup_list}"
        if len(duplicates) > 5:
            error_msg += f" (and {len(duplicates) - 5} more)"
        errors.append(error_msg)
    
    # Validate num_individuals column (non-negative integers)
    if df[num_individuals_col].isna().any():
        errors.append(f"Column '{num_individuals_col}' contains empty values")
    else:
        try:
            num_numeric = pd.to_numeric(df[num_individuals_col], errors='coerce')
            if num_numeric.isna().any():
                errors.append(f"Column '{num_individuals_col}' contains non-numeric values")
            elif (num_numeric < 0).any():
                errors.append(f"Column '{num_individuals_col}' must contain only non-negative integers")
            elif not num_numeric.equals(num_numeric.astype(int)):
                errors.append(f"Column '{num_individuals_col}' must contain integers, not decimals")
        except Exception:
            errors.append(f"Column '{num_individuals_col}' validation failed")
    
    return "; ".join(errors) if errors else None


def extract_cases_controls_metadata(df: pd.DataFrame, header_mapping: Dict[str, str]) -> SGCCasesControlsMetadata:
    """Extract metadata from a cases/controls file."""
    phenotype_col = header_mapping['phenotype']
    cases_col = header_mapping['cases']
    controls_col = header_mapping['controls']
    # Note: breakdown column is optional and not used for metadata extraction
    
    # Normalize suppressed values (e.g., '<5', '<10') to 0
    df[cases_col] = normalize_suppressed_values(df[cases_col])
    df[controls_col] = normalize_suppressed_values(df[controls_col])

    # Get distinct phenotypes
    distinct_phenotypes = df[phenotype_col].dropna().unique().tolist()

    # Calculate totals
    total_cases = pd.to_numeric(df[cases_col], errors='coerce').sum()
    total_controls = pd.to_numeric(df[controls_col], errors='coerce').sum()

    # Extract per-phenotype counts
    phenotype_counts = {}
    for _, row in df.iterrows():
        phenotype = row[phenotype_col]
        if pd.notna(phenotype):
            cases_count = pd.to_numeric(row[cases_col], errors='coerce')
            controls_count = pd.to_numeric(row[controls_col], errors='coerce')

            if not pd.isna(cases_count) and not pd.isna(controls_count):
                phenotype_counts[phenotype] = {
                    "cases": int(cases_count),
                    "controls": int(controls_count)
                }

    return SGCCasesControlsMetadata(
        file_id=None,  # Will be set when file is created
        distinct_phenotypes=distinct_phenotypes,
        total_cases=int(total_cases) if not pd.isna(total_cases) else 0,
        total_controls=int(total_controls) if not pd.isna(total_controls) else 0,
        phenotype_counts=phenotype_counts
    )


def extract_cooccurrence_metadata(df: pd.DataFrame, header_mapping: Dict[str, str]) -> SGCCoOccurrenceMetadata:
    """Extract metadata from a co-occurrence file."""
    phenotype1_col = header_mapping['phenotype1']
    phenotype2_col = header_mapping['phenotype2']
    cooccurrence_count_col = header_mapping['cooccurrence_count']
    
    # Normalize suppressed values (e.g., '<5', '<10') to 0
    df[cooccurrence_count_col] = normalize_suppressed_values(df[cooccurrence_count_col])

    # Get all distinct phenotypes from both columns
    phenotypes1 = set(df[phenotype1_col].dropna().unique())
    phenotypes2 = set(df[phenotype2_col].dropna().unique())
    distinct_phenotypes = sorted(phenotypes1.union(phenotypes2))

    # Calculate totals
    total_pairs = len(df)
    total_cooccurrence_count = pd.to_numeric(df[cooccurrence_count_col], errors='coerce').sum()

    # Extract per-phenotype-pair counts
    phenotype_pair_counts = {}
    for _, row in df.iterrows():
        phenotype1 = row[phenotype1_col]
        phenotype2 = row[phenotype2_col]
        cooccur_count = row[cooccurrence_count_col]

        if pd.notna(phenotype1) and pd.notna(phenotype2) and pd.notna(cooccur_count):
            # Create standardized pair key (sorted order)
            pair_key = '|'.join(sorted([str(phenotype1), str(phenotype2)]))
            cooccur_count_int = pd.to_numeric(cooccur_count, errors='coerce')
            if not pd.isna(cooccur_count_int):
                phenotype_pair_counts[pair_key] = int(cooccur_count_int)

    return SGCCoOccurrenceMetadata(
        file_id=None,  # Will be set when file is created
        distinct_phenotypes=distinct_phenotypes,
        total_pairs=total_pairs,
        total_cooccurrence_count=int(total_cooccurrence_count) if not pd.isna(total_cooccurrence_count) else 0,
        phenotype_pair_counts=phenotype_pair_counts
    )


def extract_cooccurrence_phenotypes(df: pd.DataFrame, header_mapping: Dict[str, str]) -> List[str]:
    """Extract distinct phenotypes from a co-occurrence file."""
    phenotype1_col = header_mapping['phenotype1']
    phenotype2_col = header_mapping['phenotype2']
    
    # Get all distinct phenotypes from both columns
    phenotypes1 = set(df[phenotype1_col].dropna().unique())
    phenotypes2 = set(df[phenotype2_col].dropna().unique())
    return sorted(phenotypes1.union(phenotypes2))


def derive_both_cases_controls_metadata(male_metadata: dict, female_metadata: dict) -> SGCCasesControlsMetadata:
    """Derive 'both' cases/controls metadata by combining male and female data."""
    # Combine distinct phenotypes from both files
    male_phenotypes = set(male_metadata.get('distinct_phenotypes', []))
    female_phenotypes = set(female_metadata.get('distinct_phenotypes', []))
    distinct_phenotypes = sorted(male_phenotypes.union(female_phenotypes))
    
    # Sum totals
    total_cases = male_metadata.get('total_cases', 0) + female_metadata.get('total_cases', 0)
    total_controls = male_metadata.get('total_controls', 0) + female_metadata.get('total_controls', 0)
    
    # Combine phenotype-specific counts
    male_phenotype_counts = male_metadata.get('phenotype_counts', {})
    female_phenotype_counts = female_metadata.get('phenotype_counts', {})
    
    combined_phenotype_counts = {}
    for phenotype in distinct_phenotypes:
        male_data = male_phenotype_counts.get(phenotype, {'cases': 0, 'controls': 0})
        female_data = female_phenotype_counts.get(phenotype, {'cases': 0, 'controls': 0})
        
        combined_phenotype_counts[phenotype] = {
            'cases': male_data.get('cases', 0) + female_data.get('cases', 0),
            'controls': male_data.get('controls', 0) + female_data.get('controls', 0)
        }
    
    return SGCCasesControlsMetadata(
        file_id=None,  # Will be set when file is created
        distinct_phenotypes=distinct_phenotypes,
        total_cases=total_cases,
        total_controls=total_controls,
        phenotype_counts=combined_phenotype_counts
    )


def derive_both_cooccurrence_metadata(male_metadata: dict, female_metadata: dict) -> SGCCoOccurrenceMetadata:
    """Derive 'both' co-occurrence metadata by combining male and female data."""
    # Combine distinct phenotypes from both files
    male_phenotypes = set(male_metadata.get('distinct_phenotypes', []))
    female_phenotypes = set(female_metadata.get('distinct_phenotypes', []))
    distinct_phenotypes = sorted(male_phenotypes.union(female_phenotypes))
    
    # Sum totals
    total_pairs = male_metadata.get('total_pairs', 0) + female_metadata.get('total_pairs', 0)
    total_cooccurrence_count = male_metadata.get('total_cooccurrence_count', 0) + female_metadata.get('total_cooccurrence_count', 0)
    
    # Combine phenotype pair counts
    male_pair_counts = male_metadata.get('phenotype_pair_counts', {})
    female_pair_counts = female_metadata.get('phenotype_pair_counts', {})
    
    combined_pair_counts = {}
    all_pairs = set(male_pair_counts.keys()).union(set(female_pair_counts.keys()))
    
    for pair_key in all_pairs:
        male_count = male_pair_counts.get(pair_key, 0)
        female_count = female_pair_counts.get(pair_key, 0)
        combined_pair_counts[pair_key] = male_count + female_count
    
    return SGCCoOccurrenceMetadata(
        file_id=None,  # Will be set when file is created
        distinct_phenotypes=distinct_phenotypes,
        total_pairs=total_pairs,
        total_cooccurrence_count=total_cooccurrence_count,
        phenotype_pair_counts=combined_pair_counts
    )


def _parse_s3_uri(uri: str) -> str:
    """Extract the S3 key from either a full s3://bucket/key URI or a bare key.
    Bucket selection is centralized to s3.BASE_BUCKET elsewhere.
    """
    if isinstance(uri, str) and uri.startswith('s3://'):
        parts = uri[5:].split('/', 1)
        key = parts[1] if len(parts) == 2 else ''
        return key
    return uri.lstrip('/')


async def combine_two_files(male_file_path: str, female_file_path: str, male_mapping: dict = None, female_mapping: dict = None) -> Tuple[str, str]:
      # Parse S3 URIs robustly and do not assume a fixed bucket
    male_key = _parse_s3_uri(male_file_path)
    female_key = _parse_s3_uri(female_file_path)
    
    male_ext = male_key.split('.')[-1].lower()
    female_ext = female_key.split('.')[-1].lower()
    
    # Determine separator for each file based on its extension
    if male_ext in ['tsv', 'txt']:
        male_separator = '\t'
    elif male_ext == 'csv':
        male_separator = ','
    else:
        male_separator = ','
    
    if female_ext in ['tsv', 'txt']:
        female_separator = '\t'
    elif female_ext == 'csv':
        female_separator = ','
    else:
        female_separator = ','
    
    try:
        bucket = s3.BASE_BUCKET
        male_response = s3.get_file_obj(male_key, bucket)
        male_content = male_response['Body'].read().decode('utf-8')
        
        female_response = s3.get_file_obj(female_key, bucket)
        female_content = female_response['Body'].read().decode('utf-8')
        
        male_df = pd.read_csv(io.StringIO(male_content), sep=male_separator)
        female_df = pd.read_csv(io.StringIO(female_content), sep=female_separator)
        
        # Standardize column names using the mappings if provided
        if male_mapping and female_mapping:
            # For cases_controls files, expect: phenotype, cases, controls, breakdown
            # For cooccurrence files, expect: phenotype1, phenotype2, cooccurrence_count
            if 'phenotype' in male_mapping and 'cases' in male_mapping:
                # Cases/controls mapping
                male_rename = {
                    male_mapping['phenotype']: 'phenotype',
                    male_mapping['cases']: 'cases', 
                    male_mapping['controls']: 'controls'
                }
                female_rename = {
                    female_mapping['phenotype']: 'phenotype',
                    female_mapping['cases']: 'cases',
                    female_mapping['controls']: 'controls'
                }
                # Add breakdown column if it exists in mapping
                if 'breakdown' in male_mapping:
                    male_rename[male_mapping['breakdown']] = 'breakdown'
                if 'breakdown' in female_mapping:
                    female_rename[female_mapping['breakdown']] = 'breakdown'
                    
                male_df = male_df.rename(columns=male_rename)
                female_df = female_df.rename(columns=female_rename)
            elif 'phenotype1' in male_mapping and 'cooccurrence_count' in male_mapping:
                # Co-occurrence mapping  
                male_df = male_df.rename(columns={
                    male_mapping['phenotype1']: 'phenotype1',
                    male_mapping['phenotype2']: 'phenotype2',
                    male_mapping['cooccurrence_count']: 'cooccurrence_count'
                })
                female_df = female_df.rename(columns={
                    female_mapping['phenotype1']: 'phenotype1', 
                    female_mapping['phenotype2']: 'phenotype2',
                    female_mapping['cooccurrence_count']: 'cooccurrence_count'
                })
        
        # Normalize numeric columns before grouping to treat '<N' as 0 and avoid str+int issues
        if all(col in male_df.columns for col in ['phenotype', 'cases', 'controls']):
            for df_ in (male_df, female_df):
                df_['cases'] = pd.to_numeric(normalize_suppressed_values(df_['cases']), errors='coerce').fillna(0).astype(int)
                df_['controls'] = pd.to_numeric(normalize_suppressed_values(df_['controls']), errors='coerce').fillna(0).astype(int)
        elif all(col in male_df.columns for col in ['phenotype1', 'phenotype2', 'cooccurrence_count']):
            for df_ in (male_df, female_df):
                df_['cooccurrence_count'] = pd.to_numeric(normalize_suppressed_values(df_['cooccurrence_count']), errors='coerce').fillna(0).astype(int)
        
        # Aggregate by phenotype (for cases_controls) or phenotype pair (for cooccurrence)
        combined_df = pd.concat([male_df, female_df], ignore_index=True)
        
        # Determine grouping columns based on file type
        if 'phenotype' in combined_df.columns and 'cases' in combined_df.columns:
            # Cases/controls file - group by phenotype and sum cases/controls
            # Preserve breakdown column by concatenating values if present
            agg_dict = {
                'cases': 'sum',
                'controls': 'sum'
            }
            if 'breakdown' in combined_df.columns:
                agg_dict['breakdown'] = lambda x: ';'.join(x.dropna().astype(str))
            combined_df = combined_df.groupby('phenotype', as_index=False).agg(agg_dict)
        elif 'phenotype1' in combined_df.columns and 'phenotype2' in combined_df.columns:
            # Co-occurrence file - group by phenotype pair and sum cooccurrence_count
            combined_df = combined_df.groupby(['phenotype1', 'phenotype2'], as_index=False).agg({
                'cooccurrence_count': 'sum'
            })
        
        combined_content = combined_df.to_csv(sep='\t', index=False)
        
        return combined_content, 'tsv'
        
    except Exception as e:
        raise Exception(f"Error combining files {male_file_path} and {female_file_path}: {str(e)}")


async def generate_both_file_from_male_female(
    cohort_id: str,
    files_by_type: dict,
    file_type_prefix: str  # "cases_controls" or "cooccurrence"
) -> None:
    """Generate a 'both' file by combining male and female files of the same type."""
    
    male_type = f"{file_type_prefix}_male"
    female_type = f"{file_type_prefix}_female"
    both_type = f"{file_type_prefix}_both"
    
    # Check if both male and female files exist
    if male_type not in files_by_type or female_type not in files_by_type:
        return
    
    # Check if 'both' file already exists and delete it
    if both_type in files_by_type:
        both_file_id = files_by_type[both_type]['file_id']
        query.delete_sgc_cases_controls_metadata(engine, both_file_id)
        query.delete_sgc_cooccurrence_metadata(engine, both_file_id)
        query.delete_sgc_cohort_file(engine, both_file_id)
    
    # Combine the actual file contents
    male_file_path = files_by_type[male_type]['file_path']
    female_file_path = files_by_type[female_type]['file_path']
    male_mapping = files_by_type[male_type].get('column_mapping')
    female_mapping = files_by_type[female_type].get('column_mapping')
    combined_content, file_ext = await combine_two_files(male_file_path, female_file_path, male_mapping, female_mapping)
    
    # Always output as TSV regardless of input formats
    content_type = 'text/tab-separated-values'
    separator = '\t'
    file_ext = 'tsv'
    
    # Upload combined file to the configured SGC bucket
    upload_bucket = s3.BASE_BUCKET
    s3_path = f"sgc/{cohort_id}/{both_type}/combined_{both_type}.{file_ext}"
    
    # Use boto3 directly since s3 module doesn't have a put_object wrapper
    import boto3
    s3_client = boto3.client('s3', region_name=s3.S3_REGION)
    s3_client.put_object(
        Bucket=upload_bucket,
        Key=s3_path,
        Body=combined_content.encode('utf-8'),
        ContentType=content_type
    )
    
    # Create cohort file record for the combined file
    cohort_file = SGCCohortFile(
        cohort_id=cohort_id,
        file_type=both_type,
        file_path=f"s3://{upload_bucket}/{s3_path}",
        file_name=f"combined_{both_type}.{file_ext}",
        file_size=len(combined_content.encode('utf-8'))
    )
    
    both_file_id = query.insert_sgc_cohort_file(engine, cohort_file)
    
    # Parse combined content and extract metadata
    df = pd.read_csv(io.StringIO(combined_content), sep=separator)
    
    if file_type_prefix == "cases_controls":
        # Assume standard column structure: phenotype, cases, controls
        header_mapping = {'phenotype': df.columns[0], 'cases': df.columns[1], 'controls': df.columns[2]}
        both_metadata = extract_cases_controls_metadata(df, header_mapping)
        both_metadata.file_id = both_file_id
        query.insert_sgc_cases_controls_metadata(engine, both_metadata)
    elif file_type_prefix == "cooccurrence":
        # Assume standard column structure: phenotype1, phenotype2, cooccurrence_count
        header_mapping = {'phenotype1': df.columns[0], 'phenotype2': df.columns[1], 'cooccurrence_count': df.columns[2]}
        both_metadata = extract_cooccurrence_metadata(df, header_mapping)
        both_metadata.file_id = both_file_id
        query.insert_sgc_cooccurrence_metadata(engine, both_metadata)


def validate_cases_controls_file_consistency(cohort_id: str) -> Optional[str]:
    try:
        cohort_files = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_files:
            return "cases/controls check: Cohort not found"
        
        files_by_type = {}
        metadata_by_type = {}
        
        for file_data in cohort_files:
            if file_data.get('file_type') and file_data['file_type'].startswith('cases_controls'):
                file_type = file_data['file_type']
                files_by_type[file_type] = file_data
                
                if file_data.get('file_id'):
                    try:
                        cc_metadata = query.get_sgc_cases_controls_metadata(engine, file_data['file_id'])
                        if cc_metadata:
                            metadata_by_type[file_type] = cc_metadata[0] if isinstance(cc_metadata, list) else cc_metadata
                    except Exception:
                        pass
        
        required_types = {'cases_controls_male', 'cases_controls_female', 'cases_controls_both'}
        available_types = set(files_by_type.keys())
        missing_types = required_types - available_types
        
        if missing_types:
            return f"cases/controls check: Missing required file types: {sorted(list(missing_types))}"
        

        return None
        
    except Exception as e:
        return f"cases/controls check: Error during validation - {str(e)}"


def validate_cooccurrence_file_consistency(cohort_id: str) -> Optional[str]:
    try:
        cohort_files = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_files:
            return "co-occurrence check: Cohort not found"

        files_by_type = {}
        metadata_by_type = {}

        for file_data in cohort_files:
            if file_data.get('file_type') and file_data['file_type'].startswith('cooccurrence'):
                file_type = file_data['file_type']
                files_by_type[file_type] = file_data

                if file_data.get('file_id'):
                    try:
                        cooccur_metadata = query.get_sgc_cooccurrence_metadata(engine, file_data['file_id'])
                        if cooccur_metadata:
                            metadata_by_type[file_type] = cooccur_metadata[0] if isinstance(cooccur_metadata, list) else cooccur_metadata
                    except Exception:
                        pass

        required_types = {'cooccurrence_male', 'cooccurrence_female', 'cooccurrence_both'}
        available_types = set(files_by_type.keys())
        missing_types = required_types - available_types

        if missing_types:
            return f"co-occurrence check: Missing required file types: {sorted(list(missing_types))}"
        

        return None

    except Exception as e:
        return f"co-occurrence check: Error during validation - {str(e)}"


def validate_cohort_cross_file_consistency(cohort_id: str) -> Optional[str]:
    try:
        cohort_files = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_files:
            return "co-occurrence + cases/controls check: Cohort not found"

        cases_controls_metadata = {}
        cooccurrence_metadata = {}

        for file_data in cohort_files:
            file_type = file_data.get('file_type')
            file_id = file_data.get('file_id')

            if file_type and file_type.startswith('cases_controls'):
                if file_id:
                    try:
                        cc_metadata = query.get_sgc_cases_controls_metadata(engine, file_id)
                        if cc_metadata:
                            cases_controls_metadata[file_type] = cc_metadata[0] if isinstance(cc_metadata, list) else cc_metadata
                    except Exception:
                        pass

            elif file_type and file_type.startswith('cooccurrence'):
                if file_id:
                    try:
                        cooccur_metadata = query.get_sgc_cooccurrence_metadata(engine, file_id)
                        if cooccur_metadata:
                            cooccurrence_metadata[file_type] = cooccur_metadata[0] if isinstance(cooccur_metadata, list) else cooccur_metadata
                    except Exception:
                        pass

        file_type_mappings = {
            'cooccurrence_male': 'cases_controls_male',
            'cooccurrence_female': 'cases_controls_female',
            'cooccurrence_both': 'cases_controls_both'
        }

        for cooccur_type, cases_type in file_type_mappings.items():
            if cooccur_type in cooccurrence_metadata and cases_type in cases_controls_metadata:
                cooccur_phenotypes = set(cooccurrence_metadata[cooccur_type].get('distinct_phenotypes', []))
                cases_phenotypes = set(cases_controls_metadata[cases_type].get('distinct_phenotypes', []))

                missing_phenotypes = cooccur_phenotypes - cases_phenotypes
                if missing_phenotypes:
                    sample_missing = sorted(list(missing_phenotypes))[:5]
                    error_msg = f"co-occurrence + cases/controls check: {cooccur_type} file references phenotypes not found in {cases_type} file: {sample_missing}"
                    if len(missing_phenotypes) > 5:
                        error_msg += f" (and {len(missing_phenotypes) - 5} more)"
                    return error_msg
                
                # Validate that co-occurrence counts don't exceed cases counts
                cooccur_meta = cooccurrence_metadata[cooccur_type]
                cases_meta = cases_controls_metadata[cases_type]
                
                phenotype_pair_counts = cooccur_meta.get('phenotype_pair_counts', {})
                phenotype_counts = cases_meta.get('phenotype_counts', {})
                
                violations = []
                
                for pair_key, cooccur_count in phenotype_pair_counts.items():
                    phenotypes = pair_key.split('|')
                    if len(phenotypes) != 2:
                        continue
                    
                    phenotype1, phenotype2 = phenotypes
                    
                    cases1 = phenotype_counts.get(phenotype1, {}).get('cases', 0)
                    cases2 = phenotype_counts.get(phenotype2, {}).get('cases', 0)
                    
                    # Co-occurrence count cannot exceed the minimum of the two cases counts
                    min_cases = min(cases1, cases2) if cases1 > 0 and cases2 > 0 else 0
                    
                    if min_cases > 0 and cooccur_count > min_cases:
                        violations.append(
                            f"({phenotype1}, {phenotype2}): cooccur={cooccur_count} > min(cases={cases1}, cases={cases2})"
                        )
                
                if violations:
                    sample_violations = violations[:5]
                    error_msg = f"co-occurrence + cases/controls check: {cooccur_type} has counts exceeding cases: {sample_violations}"
                    if len(violations) > 5:
                        error_msg += f" (and {len(violations) - 5} more)"
                    return error_msg

        return None

    except Exception as e:
        return f"co-occurrence + cases/controls check: Error during validation - {str(e)}"




@router.post("/sgc-preview-cases-controls")
async def preview_sgc_cases_controls(file: UploadFile, header_mapping: SGCCasesControlsMapping = Body(...)):
    contents = await file.read(100)
    await file.seek(0)

    if contents.startswith(b'\x1f\x8b'):
        sample_lines = await file_utils.get_compressed_sample(file)
    else:
        sample_lines = await file_utils.get_text_sample(file)

    df = await file_utils.parse_file(io.StringIO('\n'.join(sample_lines)), file.filename)
    
    # Validate using cases/controls rules
    error_message, warning_message = validate_sgc_cases_controls(df, header_mapping.dict())
    
    if error_message:
        raise fastapi.HTTPException(
            status_code=400,
            detail={
                "message": "File does not meet SGC cases/controls format requirements",
                "errors": error_message
            }
        )
    
    response = {
        "valid": True,
        "columns": list(df.columns),
        "sample_row_count": len(sample_lines) - 1,
        "validation_type": "cases_controls",
        "header_mapping": header_mapping.dict(),
        "message": "File format is valid for SGC cases/controls requirements"
    }
    
    if warning_message:
        response["warnings"] = warning_message
    
    return response


@router.post("/sgc-preview-co-occurrence")
async def preview_sgc_co_occurrence(file: UploadFile, header_mapping: SGCCoOccurrenceMapping = Body(...)):
    contents = await file.read(100)
    await file.seek(0)

    if contents.startswith(b'\x1f\x8b'):
        sample_lines = await file_utils.get_compressed_sample(file)
    else:
        sample_lines = await file_utils.get_text_sample(file)

    df = await file_utils.parse_file(io.StringIO('\n'.join(sample_lines)), file.filename)
    
    # Validate using co-occurrence rules
    error_message = validate_sgc_co_occurrence(df, header_mapping.dict())
    
    if error_message:
        raise fastapi.HTTPException(
            status_code=400,
            detail={
                "message": "File does not meet SGC co-occurrence format requirements",
                "errors": error_message
            }
        )
    
    return {
        "valid": True,
        "columns": list(df.columns),
        "sample_row_count": len(sample_lines) - 1,
        "validation_type": "co_occurrence",
        "header_mapping": header_mapping.dict(),
        "message": "File format is valid for SGC co-occurrence requirements"
    }


@router.post("/sgc-validate-s3-cases-controls")
async def validate_s3_cases_controls(
    s3_path: str = Body(..., description="S3 path to file (e.g., s3://bucket/key)"),
    header_mapping: SGCCasesControlsMapping = Body(...)
):
    return {
        "message": "S3 validation not yet implemented",
        "s3_path": s3_path,
        "validation_type": "cases_controls"
    }


@router.post("/sgc-validate-s3-co-occurrence") 
async def validate_s3_co_occurrence(
    s3_path: str = Body(..., description="S3 path to file (e.g., s3://bucket/key)"),
    header_mapping: SGCCoOccurrenceMapping = Body(...)
):
    """
    Validate full SGC co-occurrence file from S3.
    """
    # Read file from S3 and create DataFrame
    # This would need to be implemented based on your S3 access patterns
    # For now, returning a placeholder
    return {
        "message": "S3 validation not yet implemented", 
        "s3_path": s3_path,
        "validation_type": "co_occurrence"
    }


# Valid ancestry codes for GWAS uploads. This list is expected to grow as
# collaborating groups provide feedback.
VALID_GWAS_ANCESTRIES = ["Combined", "AFR", "EUR", "EAS", "SAS", "AMR", "MID"]

# Valid sex stratification values for GWAS uploads.
VALID_GWAS_SEX_VALUES = ["All", "Male", "Female"]


@router.get("/sgc/gwas-ancestries")
async def get_gwas_ancestries(user: User = Depends(get_sgc_user)):
    """Return the list of valid ancestry codes for GWAS uploads."""
    return VALID_GWAS_ANCESTRIES


@router.get("/sgc/gwas-sex-values")
async def get_gwas_sex_values(user: User = Depends(get_sgc_user)):
    """Return the list of valid sex stratification values for GWAS uploads."""
    return VALID_GWAS_SEX_VALUES


@router.get("/sgc/phenotypes")
async def get_all_sgc_phenotypes(user: User = Depends(get_sgc_user)):
    return query.get_sgc_phenotypes(engine)


@router.post("/sgc/phenotypes")
async def create_sgc_phenotype(phenotype_code: str = Body(...), description: str = Body(...), user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403, detail="You need sgc-review-data permission to add phenotypes")
    
    try:
        query.insert_sgc_phenotype(engine, phenotype_code, description)
        return {"message": "Phenotype created successfully", "phenotype_code": phenotype_code}
    except Exception as e:
        if "Duplicate entry" in str(e):
            raise fastapi.HTTPException(status_code=409, detail=f"Phenotype code '{phenotype_code}' already exists")
        raise fastapi.HTTPException(status_code=500, detail=f"Error creating phenotype: {str(e)}")


@router.delete("/sgc/phenotypes/{phenotype_code}")
async def delete_sgc_phenotype(phenotype_code: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403, detail="You need sgc-review-data permission to delete phenotypes")
    
    deleted = query.delete_sgc_phenotype(engine, phenotype_code)
    if not deleted:
        raise fastapi.HTTPException(status_code=404, detail=f"Phenotype code '{phenotype_code}' not found")
    return {"message": f"Phenotype '{phenotype_code}' deleted successfully"}


@router.post("/sgc/cohorts")
async def upsert_sgc_cohort(cohort: SGCCohort, user: User = Depends(get_sgc_user)):
    from sqlalchemy.exc import IntegrityError
    
    try:
        # Set uploaded_by to current user if not provided
        if not cohort.uploaded_by:
            cohort.uploaded_by = user.user_name
            
        cohort_id = query.upsert_sgc_cohort(engine, cohort)
        
        # Determine if this was a create or update based on whether ID was provided
        was_update = cohort.id is not None
        
        # If this is an update, reset validation status since metadata may have changed
        if was_update:
            query.update_sgc_cohort_validation_status(engine, cohort_id, False)
        
        if was_update:
            # For updates, return the full cohort data (same as get_sgc_cohort_by_id)
            cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
            if cohort_data:
                return cohort_data
            else:
                # Fallback in case the cohort wasn't found after update
                raise fastapi.HTTPException(status_code=500, detail="Cohort update succeeded but could not retrieve updated data")
        else:
            # For new cohorts, return simple confirmation payload
            return {
                "message": "Cohort created successfully",
                "cohort_id": cohort_id,
                "name": cohort.name,
                "uploaded_by": cohort.uploaded_by
            }
    except IntegrityError as e:
        if "unique_cohort_name_uploader" in str(e) or "Duplicate entry" in str(e):
            raise fastapi.HTTPException(
                status_code=409, 
                detail=f"A cohort named '{cohort.name}' already exists for user '{cohort.uploaded_by}'"
            )
        raise fastapi.HTTPException(status_code=500, detail=f"Database error: {str(e)}")
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error saving cohort: {str(e)}")


@router.post("/sgc/cohort-files")
async def upload_and_create_sgc_cohort_file(
    file: UploadFile,
    cohort_id: str = Form(...),
    file_type: str = Form(...),
    validation_type: str = Form(...),
    column_mapping: str = Form(...),
    user: User = Depends(get_sgc_user)
):
    """
    Combined endpoint that validates file, uploads to S3, and creates cohort file record.
    """
    try:
        mapping = json.loads(column_mapping)
        warnings = []
        
        content = await file.read()
        df = await file_utils.parse_file(io.StringIO(content.decode('utf-8')), file.filename)
        
        error_message = None
        if validation_type == "cases_controls" or file_type.startswith("cases_controls"):
            error_message, validation_warnings = validate_sgc_cases_controls(df, mapping)
            if validation_warnings:
                warnings.append(validation_warnings)
        elif validation_type == "cooccurrence" or file_type.startswith("cooccurrence"):
            error_message = validate_sgc_co_occurrence(df, mapping)

        if error_message:
            raise fastapi.HTTPException(detail=error_message, status_code=400)
        
        # Add gender-specific sample size validation for cases/controls files
        if file_type.startswith("cases_controls"):
            # Get cohort info to validate against sample sizes
            cohort_info = query.get_sgc_cohort_by_id(engine, cohort_id)
            if not cohort_info:
                raise fastapi.HTTPException(status_code=400, detail="Invalid cohort_id: cohort does not exist")

            cohort = cohort_info[0]  # Get first row which contains cohort data
            
            cases_col = mapping.get('cases')
            controls_col = mapping.get('controls')
            if cases_col and controls_col:
                if file_type == "cases_controls_male":
                    expected_total = cohort['number_of_males']
                elif file_type == "cases_controls_female":
                    expected_total = cohort['number_of_females']
                elif file_type == "cases_controls_both":
                    expected_total = cohort['total_sample_size']
                else:
                    expected_total = None
                
                if expected_total is not None:
                    cases_values = pd.to_numeric(df[cases_col], errors='coerce')
                    controls_values = pd.to_numeric(df[controls_col], errors='coerce')
                    row_totals = cases_values + controls_values
                    
                    # Check for blocking errors first
                    blocking_errors = []
                    warning_rows = []
                    
                    for idx, (cases, controls, row_total) in enumerate(zip(cases_values, controls_values, row_totals)):
                        if pd.notna(cases) and pd.notna(controls) and pd.notna(row_total):
                            phenotype = df.iloc[idx][mapping.get('phenotype', 'phenotype')]
                            
                            # Blocking error: cases + controls > expected subjects
                            if int(row_total) > expected_total:
                                blocking_errors.append(f"{phenotype}: {int(row_total)} > {expected_total}")
                            
                            # Warning: cases + controls != expected subjects (but not over)
                            elif int(row_total) != expected_total:
                                warning_rows.append(f"{int(row_total)} < {expected_total} for {phenotype}")
                    
                    # Raise blocking errors immediately
                    if blocking_errors:
                        sample_errors = blocking_errors[:5]
                        error_msg = f"Validation failed for {file_type.split('_')[-1]} subjects. Errors: {sample_errors}"
                        if len(blocking_errors) > 5:
                            error_msg += f" (and {len(blocking_errors) - 5} more)"
                        raise fastapi.HTTPException(status_code=400, detail=error_msg)
                    
                    # Add warnings for non-matching totals
                    if warning_rows:
                        sample_warnings = warning_rows[:5]
                        warning_msg = f"Cases+controls less than expected subjects: {sample_warnings}"
                        if len(warning_rows) > 5:
                            warning_msg += f" (and {len(warning_rows) - 5} more)"
                        warnings.append(warning_msg)

        # Add validation for co-occurrence files
        if file_type.startswith("cooccurrence"):
            # Get cohort info to validate against sample sizes
            cohort_info = query.get_sgc_cohort_by_id(engine, cohort_id)
            if not cohort_info:
                raise fastapi.HTTPException(status_code=400, detail="Invalid cohort_id: cohort does not exist")

            cohort = cohort_info[0]  # Get first row which contains cohort data

            # Validate that the file type is one of the three supported co-occurrence types
            valid_cooccurrence_types = {"cooccurrence_male", "cooccurrence_female", "cooccurrence_both"}
            if file_type not in valid_cooccurrence_types:
                raise fastapi.HTTPException(
                    status_code=400,
                    detail=f"Invalid co-occurrence file type: {file_type}. Must be one of: {valid_cooccurrence_types}"
                )

            # Validate co-occurrence counts against cohort sample sizes
            cooccurrence_count_col = mapping.get('cooccurrence_count')
            if cooccurrence_count_col:
                # Check that individual co-occurrence counts don't exceed the relevant sample size
                cooccurrence_counts = pd.to_numeric(df[cooccurrence_count_col], errors='coerce')
                max_cooccurrence = cooccurrence_counts.max() if not cooccurrence_counts.isna().all() else 0

                # Determine the maximum allowed count based on file type
                if file_type == "cooccurrence_male":
                    max_allowed = cohort['number_of_males']
                    if max_cooccurrence > max_allowed:
                        raise fastapi.HTTPException(
                            status_code=400,
                            detail=f"Male co-occurrence file contains counts ({max_cooccurrence}) exceeding cohort male count ({max_allowed})"
                        )
                elif file_type == "cooccurrence_female":
                    max_allowed = cohort['number_of_females']
                    if max_cooccurrence > max_allowed:
                        raise fastapi.HTTPException(
                            status_code=400,
                            detail=f"Female co-occurrence file contains counts ({max_cooccurrence}) exceeding cohort female count ({max_allowed})"
                        )
                elif file_type == "cooccurrence_both":
                    max_allowed = cohort['total_sample_size']
                    if max_cooccurrence > max_allowed:
                        raise fastapi.HTTPException(
                            status_code=400,
                            detail=f"Combined co-occurrence file contains counts ({max_cooccurrence}) exceeding cohort total sample size ({max_allowed})"
                        )

        # Upload to S3
        s3_path = f"sgc/{cohort_id}/{file_type}/{file.filename}"
        await file.seek(0)  # Reset file pointer
        file_content = await file.read()
        
        # Upload to S3 using boto3
        import boto3
        s3_client = boto3.client('s3', region_name=s3.S3_REGION)
        bucket = s3.BASE_BUCKET
        
        s3_client.put_object(
            Bucket=bucket,
            Key=s3_path,
            Body=file_content,
            ContentType=file.content_type or 'application/octet-stream'
        )
        
        # Create cohort file record  
        cohort_file = SGCCohortFile(
            cohort_id=cohort_id,
            file_type=file_type,
            file_path=f"s3://{bucket}/{s3_path}",
            file_name=file.filename,
            file_size=len(file_content),
            column_mapping=mapping
        )

        file_id = query.insert_sgc_cohort_file(engine, cohort_file)

        # Reset validation status since a new file was added
        query.update_sgc_cohort_validation_status(engine, cohort_id, False)

        # Extract and store metadata based on file type
        if validation_type == "cases_controls" or file_type.startswith("cases_controls"):
            metadata = extract_cases_controls_metadata(df, mapping)
            metadata.file_id = file_id
            query.insert_sgc_cases_controls_metadata(engine, metadata)
        elif validation_type == "cooccurrence" or file_type.startswith("cooccurrence"):
            metadata = extract_cooccurrence_metadata(df, mapping)
            metadata.file_id = file_id
            query.insert_sgc_cooccurrence_metadata(engine, metadata)
        
        response = {
            "message": "File validated, uploaded, and saved successfully",
            "file_id": file_id,
            "cohort_id": cohort_id,
            "file_type": file_type,
            "file_name": file.filename,
            "file_path": cohort_file.file_path,
            "validation_type": validation_type,
            "file_size": cohort_file.file_size
        }
        
        if warnings:
            response["warnings"] = warnings
            response["message"] = "File uploaded successfully with warnings"
        
        return response
        
    except json.JSONDecodeError:
        raise fastapi.HTTPException(status_code=400, detail="Invalid column_mapping JSON")
    except fastapi.HTTPException:
        raise
    except Exception as e:
        if "Duplicate entry" in str(e):
            raise fastapi.HTTPException(
                status_code=409, 
                detail=f"A file of type '{file_type}' already exists for this cohort. Delete the existing file first."
            )
        elif "Cannot add or update a child row" in str(e) or "foreign key constraint fails" in str(e):
            raise fastapi.HTTPException(
                status_code=400,
                detail="Invalid cohort_id: cohort does not exist"
            )
        raise fastapi.HTTPException(status_code=500, detail=f"Error processing file: {str(e)}")


@router.get("/sgc/cohorts")
async def get_sgc_cohorts(user: User = Depends(get_sgc_user)):
    """
    Get SGC cohorts with their associated files.
    - Users with 'sgc-review-data' permission can see all cohorts
    - Other users can only see cohorts they uploaded
    """
    try:
        # Check if user has review permissions to see all cohorts
        if check_review_permissions(user):
            # Reviewer can see all cohorts
            cohorts = query.get_sgc_cohorts_with_files(engine, uploaded_by=None)
        else:
            # Regular user can only see their own cohorts
            cohorts = query.get_sgc_cohorts_with_files(engine, uploaded_by=user.user_name)
        
        return cohorts
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error retrieving cohorts: {str(e)}")


@router.get("/sgc/cohorts/{cohort_id}")
async def get_sgc_cohort_by_id(cohort_id: str, user: User = Depends(get_sgc_user)):
    """
    Get a single SGC cohort by ID with its associated files.
    - Users with 'sgc-review-data' permission can see any cohort
    - Other users can only see cohorts they uploaded
    """
    try:
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Cohort not found")
        
        # Check permissions: either the user owns the cohort or has review permissions
        cohort_owner = cohort_data[0]['uploaded_by']  # First row has cohort info
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403, 
                detail="You can only view cohorts you uploaded"
            )
        
        return cohort_data
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error retrieving cohort: {str(e)}")


@router.delete("/sgc/cohorts/{cohort_id}")
async def delete_sgc_cohort(cohort_id: str, user: User = Depends(get_sgc_user)):
    """
    Delete an SGC cohort and all associated files.
    - Only users with 'sgc-review-data' permission can delete cohorts
    """
    try:
        # Check permissions: only reviewers can delete cohorts
        if not check_review_permissions(user):
            raise fastapi.HTTPException(
                status_code=403, 
                detail="Only reviewers can delete cohorts"
            )
        
        # Check if cohort exists
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Cohort not found")
        
        # Delete the cohort (CASCADE will handle associated files and metadata)
        deleted = query.delete_sgc_cohort(engine, cohort_id)
        if not deleted:
            raise fastapi.HTTPException(status_code=404, detail="Cohort not found")
        
        return {"message": "Cohort deleted successfully", "cohort_id": cohort_id}
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error deleting cohort: {str(e)}")


@router.delete("/sgc/cohort-files/{file_id}")
async def delete_sgc_cohort_file(file_id: str, user: User = Depends(get_sgc_user)):
    """
    Delete an SGC cohort file.
    - Users can delete files from cohorts they uploaded
    - Users with 'sgc-review-data' permission can delete any file
    """
    try:
        # Get the owner of the file
        file_owner = query.get_sgc_cohort_file_owner(engine, file_id)
        if not file_owner:
            raise fastapi.HTTPException(status_code=404, detail="File not found")
        
        # Check permissions: either the user owns the file or has review permissions
        if not (file_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403, 
                detail="You can only delete files from cohorts you uploaded"
            )
        
        # Get file info and cohort_id before deleting
        file_info = query.get_sgc_cohort_file_by_id(engine, file_id)
        if not file_info:
            raise fastapi.HTTPException(status_code=404, detail="File not found")
        
        cohort_id = file_info['cohort_id']
        file_type = file_info['file_type']
        
        # Delete associated metadata first (foreign key will handle cascade, but let's be explicit)
        # Try to delete both types of metadata (only one will exist per file)
        query.delete_sgc_cases_controls_metadata(engine, file_id)
        query.delete_sgc_cooccurrence_metadata(engine, file_id)
        
        # Delete the file
        deleted = query.delete_sgc_cohort_file(engine, file_id)
        if not deleted:
            raise fastapi.HTTPException(status_code=404, detail="File not found")
        
        # If deleting a male or female file, also delete the corresponding 'both' file
        # since the 'both' file was generated by combining male and female files
        if file_type in ['cases_controls_male', 'cases_controls_female', 'cooccurrence_male', 'cooccurrence_female']:
            # Determine the file type prefix (cases_controls or cooccurrence)
            file_type_prefix = file_type.rsplit('_', 1)[0]  # e.g., 'cases_controls_male' -> 'cases_controls'
            both_file_type = f"{file_type_prefix}_both"
            
            # Get all files for this cohort to find the 'both' file
            cohort_files = query.get_sgc_cohort_by_id(engine, cohort_id)
            if cohort_files:
                for cohort_file in cohort_files:
                    if cohort_file.get('file_type') == both_file_type and cohort_file.get('file_id'):
                        both_file_id = cohort_file['file_id']
                        # Delete metadata and file for 'both' file
                        query.delete_sgc_cases_controls_metadata(engine, both_file_id)
                        query.delete_sgc_cooccurrence_metadata(engine, both_file_id)
                        query.delete_sgc_cohort_file(engine, both_file_id)
                        break
        
        # Reset validation status since files have changed
        if cohort_id:
            query.update_sgc_cohort_validation_status(engine, cohort_id, False)
        
        return {"message": "File deleted successfully", "file_id": file_id}
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error deleting file: {str(e)}")


@router.post("/sgc/cohorts/{cohort_id}/validate-all-consistency")
async def validate_sgc_cohort_all_consistency(cohort_id: str, user: User = Depends(get_sgc_user)):
    try:
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Cohort not found")

        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403,
                detail="You can only validate cohorts you uploaded"
            )

        # Generate 'both' files by combining male and female files
        files_by_type = {}
        for file_data in cohort_data:
            if file_data.get('file_type'):
                file_type = file_data['file_type']
                files_by_type[file_type] = file_data

        # Generate 'both' cases/controls file if male and female files exist
        await generate_both_file_from_male_female(cohort_id, files_by_type, "cases_controls")

        # Generate 'both' co-occurrence file if male and female files exist  
        await generate_both_file_from_male_female(cohort_id, files_by_type, "cooccurrence")

        # Now run validation checks (which will now include the generated 'both' files)
        cases_controls_error = validate_cases_controls_file_consistency(cohort_id)
        if cases_controls_error:
            raise fastapi.HTTPException(status_code=400, detail=cases_controls_error)

        cooccurrence_error = validate_cooccurrence_file_consistency(cohort_id)
        if cooccurrence_error:
            raise fastapi.HTTPException(status_code=400, detail=cooccurrence_error)

        cross_file_error = validate_cohort_cross_file_consistency(cohort_id)
        if cross_file_error:
            raise fastapi.HTTPException(status_code=400, detail=cross_file_error)

        # All validations passed, update the validation status
        query.update_sgc_cohort_validation_status(engine, cohort_id, True)

        return {
            "message": "Cohort validated successfully - 'both' files generated by combining male/female files and all consistency checks passed", 
            "validation_status": True
        }

    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error during validation: {str(e)}")




@router.get("/sgc/cohort-files/{file_id}")
async def download_sgc_cohort_file(file_id: str, user: User = Depends(get_sgc_user)):
    """
    Download an SGC cohort file.
    - Users can download files from cohorts they uploaded
    - Users with 'sgc-review-data' permission can download any file
    Returns a redirect to a presigned S3 URL for the file download.
    """
    try:
        # Get the file information
        file_info = query.get_sgc_cohort_file_by_id(engine, file_id)
        if not file_info:
            raise fastapi.HTTPException(status_code=404, detail="File not found")
        
        # Get the owner of the file for permission checking
        file_owner = query.get_sgc_cohort_file_owner(engine, file_id)
        if not file_owner:
            raise fastapi.HTTPException(status_code=404, detail="File not found")
        
        # Check permissions: either the user owns the file or has review permissions
        if not (file_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403, 
                detail="You can only download files from cohorts you uploaded"
            )
        
        # Get the S3 path and create a presigned URL using the configured bucket
        s3_full_path = file_info['file_path']
        # Derive key from stored path (accept full URI or bare key)
        if s3_full_path.startswith('s3://'):
            parts = s3_full_path[5:].split('/', 1)
            s3_path = parts[1] if len(parts) == 2 else ''
        else:
            s3_path = s3_full_path.lstrip('/')
        
        presigned_url = s3.get_signed_url(s3.BASE_BUCKET, s3_path)
        
        # Return the presigned URL in response payload
        return {
            "presigned_url": presigned_url,
            "file_name": file_info['file_name'],
            "file_size": file_info['file_size']
        }
        
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error downloading file: {str(e)}")


@router.get("/sgc/download-all-files")
async def download_all_sgc_files(user: User = Depends(get_sgc_user)):
    """
    Download a pre-built ZIP archive of SGC cohort files.
    Requires 'sgc-review-data' permission.
    The archive is generated by a scheduled job (scripts/build_sgc_archive.py).
    GWAS summary-stat files are not included; fetch them individually via the SGC UI.
    Returns a presigned S3 URL for the archive download.
    """
    if not check_review_permissions(user):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You need 'sgc-review-data' permission to download the full archive"
        )

    archive_key = "sgc/exports/sgc-all-files.zip"
    s3_client = boto3.client('s3', region_name=s3.S3_REGION)

    try:
        metadata = s3_client.head_object(Bucket=s3.BASE_BUCKET, Key=archive_key)
    except ClientError:
        raise fastapi.HTTPException(
            status_code=404,
            detail="Archive not yet available. It is generated on a scheduled basis."
        )

    presigned_url = s3.get_signed_url(s3.BASE_BUCKET, archive_key)
    return {
        "presigned_url": presigned_url,
        "file_name": "sgc-all-files.zip",
        "file_size": metadata['ContentLength'],
        "last_modified": metadata['LastModified'].isoformat()
    }


@router.get("/sgc/users")
async def get_all_sgc_users(user: User = Depends(get_sgc_user)):
    """
    Get all SGC users from the dig-user-service.
    Requires 'sgc-review-data' permission.
    """
    if not check_review_permissions(user):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You need 'sgc-review-data' permission to list users"
        )

    token = UPLOADER_TOKEN or REVIEWER_TOKEN

    if not token:
        raise fastapi.HTTPException(
            status_code=500,
            detail="No token configured for user service access"
        )

    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"{USER_SERVICE_URL}/api/auth/list-users/",
                params={"token": token}
            )

            if response.status_code == 200:
                return response.json()
            else:
                try:
                    error_detail = response.json()
                except:
                    error_detail = response.text

                raise fastapi.HTTPException(
                    status_code=response.status_code,
                    detail=f"Failed to retrieve users: {error_detail}"
                )

    except httpx.RequestError as e:
        raise fastapi.HTTPException(
            status_code=503,
            detail=f"User service unavailable: {str(e)}"
        )
    except Exception as e:
        raise fastapi.HTTPException(
            status_code=500,
            detail=f"Error retrieving users: {str(e)}"
        )


@router.post("/sgc/create-user")
async def create_sgc_user(request: NewUserRequest, user: User = Depends(get_sgc_user)):
    """
    Create a new SGC user via the dig-user-service.
    Requires 'sgc-add-user' permission.
    """
    # Check permissions
    if not check_add_user_permissions(user):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You need 'sgc-add-user' permission to create users"
        )

    # Get the appropriate token based on user type
    token = None
    if request.user_type == 'uploader':
        token = UPLOADER_TOKEN
    elif request.user_type == 'reviewer':
        token = REVIEWER_TOKEN
    else:
        raise fastapi.HTTPException(
            status_code=400,
            detail=f"Invalid user_type: {request.user_type}. Must be 'uploader' or 'reviewer'"
        )

    if not token:
        raise fastapi.HTTPException(
            status_code=500,
            detail=f"No token configured for user_type: {request.user_type}"
        )

    try:
        # Prepare the request data for dig-user-service
        user_data = {
            "token": token,
            "username": request.user_name,
            "password": request.password
        }

        # Add optional fields if provided
        if request.first_name:
            user_data["first_name"] = request.first_name
        if request.last_name:
            user_data["last_name"] = request.last_name
        if request.user_name:  # Use username as email if not provided separately
            user_data["email"] = request.user_name

        # Make the request to dig-user-service
        async with httpx.AsyncClient() as client:
            response = await client.post(
                f"{USER_SERVICE_URL}/api/auth/create-user/",
                data=user_data  # Use form data as specified in the API
            )

            if response.status_code == 200 or response.status_code == 201:
                return {
                    "message": "User created successfully",
                    "username": request.user_name,
                    "user_type": request.user_type
                }
            else:
                # Try to get error details from response
                try:
                    error_detail = response.json()
                except:
                    error_detail = response.text

                raise fastapi.HTTPException(
                    status_code=response.status_code,
                    detail=f"Failed to create user: {error_detail}"
                )

    except httpx.RequestError as e:
        raise fastapi.HTTPException(
            status_code=503,
            detail=f"User service unavailable: {str(e)}"
        )
    except Exception as e:
        raise fastapi.HTTPException(
            status_code=500,
            detail=f"Error creating user: {str(e)}"
        )

@router.get("/sgc/phenotype-case-counts-by-sex", response_model=List[SGCPhenotypeCaseCountsBySex])
async def get_sgc_phenotype_case_counts_by_sex_endpoint(user: User = Depends(get_sgc_user)):
    """
    Get case and control counts by phenotype broken down by sex across all SGC cohorts.
    Returns statistics showing how many male/female/both cases and controls exist for each phenotype.
    Requires 'sgc-review-data' permission.
    """
    if not check_review_permissions(user):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You need 'sgc-review-data' permission to access phenotype case counts by sex"
        )
    
    try:
        results = query.get_sgc_phenotype_case_counts_by_sex(engine)
        return results
    except Exception as e:
        raise fastapi.HTTPException(
            status_code=500,
            detail=f"Error retrieving phenotype case counts by sex: {str(e)}"
        )


class GWASUploadInitRequest(BaseModel):
    cohort_id: str
    dataset: str
    phenotype: str
    ancestry: str
    filename: str
    column_mapping: Dict[str, str]
    cases: Optional[int] = None
    controls: Optional[int] = None
    metadata: Optional[Dict] = None


class GWASUploadConfirmRequest(BaseModel):
    cohort_id: str
    dataset: str
    phenotype: str
    ancestry: str
    filename: str
    file_size: int
    s3_key: str
    column_mapping: Dict[str, str]
    cases: Optional[int] = None
    controls: Optional[int] = None
    metadata: Optional[Dict] = None


def _require_imputation_quality_mapping(column_mapping: dict):
    """New GWAS uploads must map an imputation-quality (INFO) column. Raises 400
    if col_imputation_quality is absent, None, or blank. Applies only to the two
    GWAS-file create endpoints (not the phase-0 /sgc/cohort-files endpoint)."""
    value = (column_mapping or {}).get("col_imputation_quality")
    if not (value and str(value).strip()):
        raise fastapi.HTTPException(
            status_code=400,
            detail="An INFO / imputation-quality column mapping (col_imputation_quality) is required.")


@router.post("/sgc/gwas-upload-url")
async def generate_gwas_upload_url(request: GWASUploadInitRequest, user: User = Depends(get_sgc_user)):
    try:
        cohort_data = query.get_sgc_cohort_by_id(engine, request.cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail=f"Cohort {request.cohort_id} not found")
        
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(status_code=403, detail="You can only upload files to cohorts you own")
        
        s3_key = f"sgc/gwas/{request.cohort_id}/{request.dataset}/{request.phenotype}/{request.filename}"
        
        presigned_url = s3.generate_presigned_url(
            'put_object',
            params={'Bucket': s3.BASE_BUCKET, 'Key': s3_key},
            expires_in=7200
        )
        
        return {
            "presigned_url": presigned_url,
            "s3_key": s3_key,
            "s3_path": f"s3://{s3.BASE_BUCKET}/{s3_key}",
            "expires_in_seconds": 7200
        }
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error generating upload URL: {str(e)}")


@router.post("/sgc/confirm-gwas-upload")
async def confirm_gwas_upload(request: GWASUploadConfirmRequest, background_tasks: BackgroundTasks, user: User = Depends(get_sgc_user)):
    try:
        cohort_data = query.get_sgc_cohort_by_id(engine, request.cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail=f"Cohort {request.cohort_id} not found")
        
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(status_code=403, detail="You can only upload files to cohorts you own")

        _require_imputation_quality_mapping(request.column_mapping)

        # Check for duplicate GWAS file
        existing = query.get_sgc_gwas_file_by_s3_path(engine, request.s3_key)
        if existing:
            raise fastapi.HTTPException(
                status_code=409,
                detail=f"A GWAS file already exists at this path. Delete the existing file (id: {existing['id']}) before uploading a new one."
            )

        s3_client = boto3.client('s3', region_name=s3.S3_REGION)
        try:
            response = s3_client.get_object(Bucket=s3.BASE_BUCKET, Key=request.s3_key)
            # Read first chunk to validate format
            file_chunk = response['Body'].read(8192)  # Read first 8KB for validation
            
            is_valid, error_msg = await file_utils.validate_tab_delimited_format(file_chunk)
            if not is_valid:
                raise fastapi.HTTPException(status_code=400, detail=f"Invalid file format: {error_msg}")
                
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                raise fastapi.HTTPException(status_code=404, detail=f"File not found in S3. Please upload the file first.")
            raise
        except fastapi.HTTPException:
            raise
        
        full_metadata = request.metadata or {}
        
        gwas_file = SGCGWASFile(
            cohort_id=request.cohort_id,
            dataset=request.dataset,
            phenotype=request.phenotype,
            ancestry=request.ancestry,
            file_name=request.filename,
            file_size=request.file_size,
            s3_path=request.s3_key,
            uploaded_by=user.user_name,
            column_mapping=request.column_mapping,
            cases=request.cases,
            controls=request.controls,
            metadata=full_metadata
        )
        
        file_id = query.insert_sgc_gwas_file(engine, gwas_file)

        return {
            "message": "GWAS file upload confirmed",
            "file_id": file_id,
            "cohort_id": request.cohort_id,
            "dataset": request.dataset,
            "phenotype": request.phenotype,
            "ancestry": request.ancestry,
            "file_name": request.filename,
            "file_size": request.file_size,
            "s3_path": f"s3://{s3.BASE_BUCKET}/{request.s3_key}",
            "uploaded_by": user.user_name
        }
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error confirming upload: {str(e)}")


@router.post("/sgc/upload-gwas-stream")
async def upload_gwas_stream(
    request: Request,
    background_tasks: BackgroundTasks,
    user: User = Depends(get_sgc_user)
):
    """Stream upload GWAS file directly to S3 without writing to disk.
    
    This endpoint uses StreamingFormDataParser to stream the file directly to S3
    without buffering the entire file in memory or on disk.
    
    Required headers:
    - cohort_id: Cohort ID
    - dataset: Dataset name
    - phenotype: Phenotype code
    - ancestry: Ancestry code
    - column_mapping: JSON string of column mappings
    - filename: Name of the file being uploaded
    
    Optional headers:
    - cases: Number of cases (integer)
    - controls: Number of controls (integer)
    - metadata: JSON string of additional metadata
    """
    try:
        # Extract metadata from headers
        cohort_id = request.headers.get('cohort_id')
        dataset = request.headers.get('dataset')
        phenotype = request.headers.get('phenotype')
        ancestry = request.headers.get('ancestry')
        column_mapping_str = request.headers.get('column_mapping')
        filename = request.headers.get('filename')
        metadata_str = request.headers.get('metadata')
        cases_str = request.headers.get('cases')
        controls_str = request.headers.get('controls')
        
        # Parse optional cases and controls
        cases = None
        controls = None
        if cases_str:
            try:
                cases = int(cases_str)
            except ValueError:
                raise fastapi.HTTPException(status_code=400, detail="cases header must be an integer")
        if controls_str:
            try:
                controls = int(controls_str)
            except ValueError:
                raise fastapi.HTTPException(status_code=400, detail="controls header must be an integer")
        
        # Validate required fields
        if not all([cohort_id, dataset, phenotype, ancestry, column_mapping_str, filename]):
            raise fastapi.HTTPException(
                status_code=400,
                detail="Missing required headers: cohort_id, dataset, phenotype, ancestry, column_mapping, filename"
            )
        
        # Validate cohort access
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail=f"Cohort {cohort_id} not found")
        
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(status_code=403, detail="You can only upload files to cohorts you own")
        
        # Parse JSON fields
        try:
            col_map = json.loads(column_mapping_str)
        except json.JSONDecodeError as e:
            raise fastapi.HTTPException(status_code=400, detail=f"Invalid column_mapping JSON: {str(e)}")

        _require_imputation_quality_mapping(col_map)

        meta_dict = {}
        if metadata_str:
            try:
                meta_dict = json.loads(metadata_str)
            except json.JSONDecodeError as e:
                raise fastapi.HTTPException(status_code=400, detail=f"Invalid metadata JSON: {str(e)}")
        
        # Construct S3 path
        s3_key = f"sgc/gwas/{cohort_id}/{dataset}/{phenotype}/{filename}"
        s3_path = f"s3://{s3.BASE_BUCKET}/{s3_key}"

        # Check for duplicate GWAS file
        existing = query.get_sgc_gwas_file_by_s3_path(engine, s3_key)
        if existing:
            raise fastapi.HTTPException(
                status_code=409,
                detail=f"A GWAS file already exists at this path. Delete the existing file (id: {existing['id']}) before uploading a new one."
            )

        # Stream the file to S3
        file_size = 0
        parser = StreamingFormDataParser(request.headers)
        s3_target = GzipS3Target(s3_path, mode='wb')
        parser.register('file', s3_target)

        async for chunk in request.stream():
            parser.data_received(chunk)
            file_size += len(chunk)

        if file_size == 0:
            raise fastapi.HTTPException(status_code=400, detail="File is empty")
        
        # Save to database
        gwas_file = SGCGWASFile(
            cohort_id=cohort_id,
            dataset=dataset,
            phenotype=phenotype,
            ancestry=ancestry,
            file_name=filename,
            file_size=file_size,
            s3_path=s3_key,
            uploaded_by=user.user_name,
            column_mapping=col_map,
            cases=cases,
            controls=controls,
            metadata=meta_dict or None
        )
        
        file_id = query.insert_sgc_gwas_file(engine, gwas_file)

        return {
            "message": "GWAS file uploaded successfully",
            "file_id": file_id,
            "cohort_id": cohort_id,
            "dataset": dataset,
            "phenotype": phenotype,
            "ancestry": ancestry,
            "file_name": filename,
            "file_size": file_size,
            "s3_path": f"s3://{s3.BASE_BUCKET}/{s3_key}",
            "uploaded_by": user.user_name
        }
        
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error uploading file: {str(e)}")


@router.get("/sgc/gwas-files/{cohort_id}")
async def get_sgc_gwas_files_by_cohort_endpoint(cohort_id: str, user: User = Depends(get_sgc_user)):
    """
    Get all GWAS files for a specific SGC cohort.
    - Users with 'sgc-review-data' permission can see files for any cohort
    - Other users can only see files for cohorts they uploaded
    """
    try:
        # Get cohort to check permissions
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Cohort not found")
        
        # Check permissions: either the user owns the cohort or has review permissions
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403, 
                detail="You can only view GWAS files for cohorts you uploaded"
            )
        
        # Get GWAS files for the cohort
        gwas_files = query.get_sgc_gwas_files_by_cohort(engine, cohort_id)
        
        return gwas_files
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error retrieving GWAS files: {str(e)}")


@router.get("/sgc/gwas-summary")
async def get_gwas_summary(user: User = Depends(get_sgc_user)):
    """
    Get summary of all GWAS files for reviewers.
    Returns phenotype, ancestry, cases, and controls for each file.
    Requires 'sgc-review-data' permission.
    """
    if not check_review_permissions(user):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You need 'sgc-review-data' permission to access GWAS summary"
        )
    
    try:
        # Get all GWAS files with their metadata
        gwas_files = query.get_all_sgc_gwas_files(engine)
        return gwas_files
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error retrieving GWAS summary: {str(e)}")


@router.get("/sgc/gwas-file/{file_id}/download")
async def download_sgc_gwas_file(file_id: str, user: User = Depends(get_sgc_user)):
    """
    Download an SGC GWAS file using a presigned S3 URL.
    - Users can download files from cohorts they uploaded
    - Users with 'sgc-review-data' permission can download any file
    Returns a presigned S3 URL for the file download.
    """
    try:
        # Get the GWAS file information
        gwas_file = query.get_sgc_gwas_file_by_id(engine, file_id)
        if not gwas_file:
            raise fastapi.HTTPException(status_code=404, detail="GWAS file not found")
        
        # Get the cohort to check permissions
        cohort_id = gwas_file['cohort_id']
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Associated cohort not found")
        
        # Check permissions: either the user owns the cohort or has review permissions
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403,
                detail="You can only download GWAS files from cohorts you uploaded"
            )
        
        # Generate presigned URL for the S3 file
        s3_key = gwas_file['s3_path']
        presigned_url = s3.get_signed_url(s3.BASE_BUCKET, s3_key)
        
        return {
            "presigned_url": presigned_url,
            "file_name": gwas_file['file_name'],
            "file_size": gwas_file['file_size'],
            "cohort_id": cohort_id,
            "dataset": gwas_file['dataset'],
            "phenotype": gwas_file['phenotype'],
            "ancestry": gwas_file['ancestry']
        }
        
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error downloading GWAS file: {str(e)}")


@router.delete("/sgc/gwas-file/{file_id}")
async def delete_sgc_gwas_file(file_id: str, user: User = Depends(get_sgc_user)):
    """
    Delete an SGC GWAS file.
    - Users can delete GWAS files from cohorts they uploaded
    - Users with 'sgc-review-data' permission can delete any GWAS file
    Removes both the S3 object and the database record.
    """
    try:
        # Get the GWAS file information
        gwas_file = query.get_sgc_gwas_file_by_id(engine, file_id)
        if not gwas_file:
            raise fastapi.HTTPException(status_code=404, detail="GWAS file not found")

        # Get the cohort to check permissions
        cohort_id = gwas_file['cohort_id']
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Associated cohort not found")

        # Check permissions: either the user owns the cohort or has review permissions
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403,
                detail="You can only delete GWAS files from cohorts you uploaded"
            )

        # Delete from S3
        s3_client = boto3.client('s3', region_name=s3.S3_REGION)
        s3_key = gwas_file['s3_path']
        try:
            s3_client.delete_object(Bucket=s3.BASE_BUCKET, Key=s3_key)
        except Exception:
            # Log but don't fail if S3 delete fails
            pass

        # Delete from database
        deleted = query.delete_sgc_gwas_file(engine, file_id)
        if not deleted:
            raise fastapi.HTTPException(status_code=404, detail="GWAS file not found")

        return {"message": "GWAS file deleted successfully", "file_id": file_id}

    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error deleting GWAS file: {str(e)}")


# ---------------------------------------------------------------------------
# SGC GWAS Row-Level Validation
# ---------------------------------------------------------------------------

GWAS_VALIDATOR_JOB_QUEUE = os.getenv('SGC_GWAS_VALIDATOR_JOB_QUEUE', 'sgc-gwas-validator-queue')
GWAS_VALIDATOR_JOB_DEFINITION = os.getenv('SGC_GWAS_VALIDATOR_JOB_DEFINITION', 'sgc-gwas-validator-job')


def _submit_gwas_validation_and_await(engine_ref, file_id, s3_path: str,
                                      column_mapping: dict, submitted_by: str,
                                      job_record_id: str, max_n: int = 0):
    """Background task: submit Batch job, poll until done, update DB.

    Follows the same pattern as batch.submit_and_await_job used by Hermes.
    """
    import time

    # pymysql returns binary(32) columns as bytes; ensure str before f-string
    # formatting so the S3 key doesn't contain a literal b'...' substring.
    if isinstance(file_id, (bytes, bytearray)):
        file_id = file_id.decode('ascii')

    batch_client = boto3.client('batch', region_name=s3.S3_REGION)
    progress_s3_key = f"sgc/gwas-validation/{file_id}/progress.json"

    try:
        response = batch_client.submit_job(
            jobName=f"sgc-gwas-validate-{file_id[:16]}",
            jobQueue=GWAS_VALIDATOR_JOB_QUEUE,
            jobDefinition=GWAS_VALIDATOR_JOB_DEFINITION,
            parameters={
                's3-path': s3_path,
                'column-mapping': json.dumps(column_mapping),
                'progress-s3-key': progress_s3_key,
                'bucket': s3.BASE_BUCKET,
                'max-n': str(max_n),
            },
        )
        batch_job_id = response['jobId']

        # Update DB record with the Batch job ID
        query.update_sgc_gwas_validation_job_status(
            engine_ref, job_record_id, 'RUNNING', batch_job_id=batch_job_id
        )

        # Poll Batch job until terminal state
        while True:
            desc = batch_client.describe_jobs(jobs=[batch_job_id])
            job_status = desc['jobs'][0]['status']
            if job_status in ('SUCCEEDED', 'FAILED'):
                break
            time.sleep(10)

        # Read final progress from S3 to get result summary
        s3_client = boto3.client('s3', region_name=s3.S3_REGION)
        try:
            progress_resp = s3_client.get_object(Bucket=s3.BASE_BUCKET, Key=progress_s3_key)
            progress = json.loads(progress_resp['Body'].read().decode('utf-8'))
            total_rows = progress.get('total_rows')
            errors_found = progress.get('errors_found', 0)
            error_samples = progress.get('error_samples', [])
        except Exception:
            total_rows = None
            errors_found = None
            error_samples = None

        final_status = 'COMPLETED' if job_status == 'SUCCEEDED' else 'FAILED'
        query.update_sgc_gwas_validation_job_status(
            engine_ref, job_record_id, final_status,
            total_rows=total_rows,
            errors_found=errors_found,
            error_summary=error_samples,
        )

    except Exception:
        # If anything goes wrong, mark the job as failed
        try:
            query.update_sgc_gwas_validation_job_status(
                engine_ref, job_record_id, 'FAILED'
            )
        except Exception:
            pass


def _kick_off_gwas_validation(background_tasks: BackgroundTasks, file_id,
                              s3_path: str, column_mapping: dict,
                              submitted_by: str, max_n: int = 0) -> str:
    """Create a DB record and schedule the background validation task.

    Returns the validation job record ID.
    """
    # pymysql returns binary(32) columns as bytes when the caller pulled file_id
    # from a SELECT (e.g. the bulk validate-all endpoint reads it from
    # get_sgc_gwas_files_needing_validation). Decode here so f-string formatting
    # produces a clean S3 key, not b'...'.
    if isinstance(file_id, (bytes, bytearray)):
        file_id = file_id.decode('ascii')

    progress_s3_key = f"sgc/gwas-validation/{file_id}/progress.json"
    job = SGCGWASValidationJob(
        file_id=file_id,
        status='SUBMITTED',
        progress_s3_key=progress_s3_key,
        submitted_by=submitted_by,
    )
    job_record_id = query.insert_sgc_gwas_validation_job(engine, job)

    background_tasks.add_task(
        _submit_gwas_validation_and_await,
        engine, file_id, s3_path, column_mapping, submitted_by, job_record_id, max_n,
    )
    return job_record_id


@router.post("/sgc/gwas-validate/{file_id}")
async def start_gwas_validation(file_id: str, background_tasks: BackgroundTasks,
                                user: User = Depends(get_sgc_user)):
    """Kick off an AWS Batch job to validate every row of a GWAS file.

    Creates a DB record in sgc_gwas_validation_jobs, submits the Batch job
    in the background, and returns immediately.
    """
    try:
        gwas_file = query.get_sgc_gwas_file_by_id(engine, file_id)
        if not gwas_file:
            raise fastapi.HTTPException(status_code=404, detail="GWAS file not found")

        # Permission check
        cohort_data = query.get_sgc_cohort_by_id(engine, gwas_file['cohort_id'])
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Associated cohort not found")
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(status_code=403, detail="You can only validate GWAS files for cohorts you own")

        cases = gwas_file.get('cases') or 0
        controls = gwas_file.get('controls') or 0
        max_n = cases + controls

        job_record_id = _kick_off_gwas_validation(
            background_tasks, file_id, gwas_file['s3_path'],
            gwas_file.get('column_mapping', {}), user.user_name, max_n,
        )

        return {
            "message": "Validation job submitted",
            "validation_job_id": job_record_id,
            "file_id": file_id,
            "progress_s3_key": f"sgc/gwas-validation/{file_id}/progress.json",
        }

    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error submitting validation job: {str(e)}")


@router.post("/sgc/cohorts/{cohort_id}/gwas-validate-all")
async def start_gwas_validation_all(cohort_id: str, background_tasks: BackgroundTasks,
                                    user: User = Depends(get_sgc_user)):
    """Kick off validation for every GWAS file in the cohort that has no
    completed or in-flight validation job.

    Returns the count of jobs submitted and the list of file IDs that were
    already validated or running (and thus skipped).
    """
    try:
        cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Cohort not found")

        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(
                status_code=403,
                detail="You can only validate GWAS files for cohorts you own",
            )

        files = query.get_sgc_gwas_files_needing_validation(engine, cohort_id)

        submitted = []
        for gwas_file in files:
            cases = gwas_file.get('cases') or 0
            controls = gwas_file.get('controls') or 0
            max_n = cases + controls
            job_record_id = _kick_off_gwas_validation(
                background_tasks, gwas_file['id'], gwas_file['s3_path'],
                gwas_file.get('column_mapping', {}) or {}, user.user_name, max_n,
            )
            submitted.append({
                "file_id": gwas_file['id'],
                "validation_job_id": job_record_id,
            })

        return {
            "message": f"Submitted {len(submitted)} validation job(s)",
            "submitted_count": len(submitted),
            "submitted": submitted,
        }

    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error submitting validation jobs: {str(e)}")


@router.get("/sgc/gwas-validate/{file_id}/progress")
async def get_gwas_validation_progress(file_id: str, user: User = Depends(get_sgc_user)):
    """Get validation status for a GWAS file.

    Returns the DB record(s) for all validation runs of this file.
    For the most recent running job, also includes live progress from S3.
    """
    try:
        gwas_file = query.get_sgc_gwas_file_by_id(engine, file_id)
        if not gwas_file:
            raise fastapi.HTTPException(status_code=404, detail="GWAS file not found")

        # Permission check
        cohort_data = query.get_sgc_cohort_by_id(engine, gwas_file['cohort_id'])
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Associated cohort not found")
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(status_code=403, detail="Access denied")

        jobs = query.get_sgc_gwas_validation_jobs_by_file_id(engine, file_id)
        if not jobs:
            return {"validation_jobs": []}

        # For the most recent job, if it's still running, enrich with live S3 progress
        latest = jobs[0]
        if latest['status'] in ('SUBMITTED', 'RUNNING') and latest.get('progress_s3_key'):
            s3_client = boto3.client('s3', region_name=s3.S3_REGION)
            try:
                resp = s3_client.get_object(Bucket=s3.BASE_BUCKET, Key=latest['progress_s3_key'])
                latest['live_progress'] = json.loads(resp['Body'].read().decode('utf-8'))
            except ClientError:
                latest['live_progress'] = None

        return {"validation_jobs": jobs}

    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error reading validation progress: {str(e)}")


@router.get("/sgc/gwas-validate/{file_id}/errors")
async def get_gwas_validation_errors_url(file_id: str, user: User = Depends(get_sgc_user)):
    """Return a presigned S3 download URL for the full validation error log (TSV).

    Returns 404 if no validation job exists for this file or no errors were recorded.
    """
    try:
        gwas_file = query.get_sgc_gwas_file_by_id(engine, file_id)
        if not gwas_file:
            raise fastapi.HTTPException(status_code=404, detail="GWAS file not found")

        cohort_data = query.get_sgc_cohort_by_id(engine, gwas_file['cohort_id'])
        if not cohort_data:
            raise fastapi.HTTPException(status_code=404, detail="Associated cohort not found")
        cohort_owner = cohort_data[0]['uploaded_by']
        if not (cohort_owner == user.user_name or check_review_permissions(user)):
            raise fastapi.HTTPException(status_code=403, detail="Access denied")

        jobs = query.get_sgc_gwas_validation_jobs_by_file_id(engine, file_id)
        if not jobs:
            raise fastapi.HTTPException(status_code=404, detail="No validation jobs found for this file")

        latest = jobs[0]
        progress_s3_key = latest.get("progress_s3_key")
        if not progress_s3_key:
            raise fastapi.HTTPException(status_code=404, detail="No error log available")

        errors_s3_key = progress_s3_key.replace("progress.json", "errors.tsv")

        s3_client = boto3.client('s3', region_name=s3.S3_REGION)
        try:
            s3_client.head_object(Bucket=s3.BASE_BUCKET, Key=errors_s3_key)
        except ClientError:
            raise fastapi.HTTPException(status_code=404, detail="No error log found — validation may still be running or no errors were found")

        presigned_url = s3_client.generate_presigned_url(
            "get_object",
            Params={"Bucket": s3.BASE_BUCKET, "Key": errors_s3_key,
                    "ResponseContentDisposition": f"attachment; filename=errors_{file_id}.tsv"},
            ExpiresIn=3600,
        )
        return {"errors_url": presigned_url, "expires_in_seconds": 3600}

    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error generating errors download URL: {str(e)}")


# ---------------------------------------------------------------------------
# SGC GWAS Cohort (Phase 1) endpoints
# Nested under /sgc/cohorts/{cohort_id}/gwas-metadata — one record per cohort.
# Deletion is handled by deleting the parent cohort (CASCADE).
# ---------------------------------------------------------------------------

@router.get("/sgc/cohorts/{cohort_id}/gwas-metadata")
async def get_sgc_gwas_metadata(cohort_id: str, user: User = Depends(get_sgc_user)):
    record = query.get_sgc_gwas_cohort_by_cohort_id(engine, cohort_id)
    if not record:
        return None
    if record['submitted_by'] != user.user_name and not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403, detail="Access denied")
    return record


@router.post("/sgc/cohorts/{cohort_id}/gwas-metadata")
async def create_sgc_gwas_metadata(cohort_id: str, cohort: SGCGWASCohort, user: User = Depends(get_sgc_user)):
    from sqlalchemy.exc import IntegrityError
    try:
        cohort.submitted_by = user.user_name
        cohort.cohort_id = cohort_id
        record_id = query.insert_sgc_gwas_cohort(engine, cohort)
        return {"message": "GWAS metadata saved successfully", "id": record_id}
    except IntegrityError:
        raise fastapi.HTTPException(status_code=409, detail="GWAS metadata already exists for this cohort")
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error saving GWAS metadata: {str(e)}")


@router.put("/sgc/cohorts/{cohort_id}/gwas-metadata")
async def update_sgc_gwas_metadata(cohort_id: str, cohort: SGCGWASCohort, user: User = Depends(get_sgc_user)):
    existing = query.get_sgc_gwas_cohort_by_cohort_id(engine, cohort_id)
    if not existing:
        raise fastapi.HTTPException(status_code=404, detail="GWAS metadata not found")
    if existing['submitted_by'] != user.user_name and not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403, detail="Access denied")

    existing_meta = existing.get('metadata') or {}
    new_meta = cohort.metadata or {}
    existing_cols = {k: v for k, v in existing_meta.items() if k.startswith('col_')}
    new_cols = {k: v for k, v in new_meta.items() if k.startswith('col_')}
    if existing_cols != new_cols and query.get_sgc_gwas_files_by_cohort(engine, cohort_id):
        raise fastapi.HTTPException(
            status_code=409,
            detail="Column name mappings cannot be changed while GWAS files are uploaded for this cohort. Delete all uploaded files first."
        )

    try:
        query.update_sgc_gwas_cohort(engine, cohort_id, cohort)
        return query.get_sgc_gwas_cohort_by_cohort_id(engine, cohort_id)
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error updating GWAS metadata: {str(e)}")


# ---------------------------------------------------------------------------
# SGC GWAS QC Plot Results (Manhattan / QQ / lambda_GC)
# ---------------------------------------------------------------------------

# QC_PLOTS_BUCKET must match the --bucket value passed to the worker by
# submit_qc_plots_batch.py. The worker writes to that bucket; the API
# reads from this one.
QC_PLOTS_BUCKET = os.getenv("DATA_REGISTRY_BUCKET", "dig-data-registry")
QC_PLOTS_PRESIGN_TTL = 900  # 15 minutes


def _qc_plots_lookup(file_id: str) -> dict:
    """Find the QC row matching file_id. 404 if missing."""
    rows = [r for r in query.get_sgc_plot_results(engine)
            if r["file_id"] == file_id]
    if not rows:
        raise fastapi.HTTPException(status_code=404,
                                    detail="No QC results for that file_id")
    return rows[0]


def _qc_plots_presign(s3_key: str | None) -> str:
    """Generate a short-lived presigned GET URL, or 404 if the key is missing."""
    if not s3_key:
        raise fastapi.HTTPException(status_code=404,
                                    detail="Plot not yet available")
    s3_client = boto3.client("s3", region_name=s3.S3_REGION)
    return s3_client.generate_presigned_url(
        "get_object",
        Params={"Bucket": QC_PLOTS_BUCKET, "Key": s3_key},
        ExpiresIn=QC_PLOTS_PRESIGN_TTL,
    )


@router.get("/sgc/qc/plots", response_model=list[SGCGWASPlotResult])
async def list_sgc_qc_plots(user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view QC plots")
    return query.get_sgc_plot_results(engine)


@router.get("/sgc/qc/plots/{file_id}/manhattan")
async def get_qc_manhattan(file_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view QC plots")
    row = _qc_plots_lookup(file_id)
    return {"url": _qc_plots_presign(row.get("manhattan_s3_key"))}


@router.get("/sgc/qc/plots/{file_id}/qq")
async def get_qc_qq(file_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view QC plots")
    row = _qc_plots_lookup(file_id)
    return {"url": _qc_plots_presign(row.get("qq_s3_key"))}


@router.get("/sgc/qc/plots/{file_id}/json")
async def get_qc_json(file_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view QC plots")
    row = _qc_plots_lookup(file_id)
    if not row.get("manhattan_s3_key"):
        raise fastapi.HTTPException(status_code=404, detail="QC not yet complete")
    # The worker writes manhattan.png, qq.png, and qc.json to the same
    # output_prefix (see sgc_qc_plots/qc_plots.py). We derive the qc.json
    # key from manhattan_s3_key rather than storing it separately on the
    # DB row.
    prefix = row["manhattan_s3_key"].rsplit("/", 1)[0]
    s3_client = boto3.client("s3", region_name=s3.S3_REGION)
    try:
        obj = s3_client.get_object(Bucket=QC_PLOTS_BUCKET, Key=f"{prefix}/qc.json")
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            raise fastapi.HTTPException(status_code=404, detail="qc.json not found in S3")
        raise
    return fastapi.responses.Response(content=obj["Body"].read(),
                                      media_type="application/json")


@router.get("/sgc/munge/{file_id}", response_model=SGCMungeResult)
async def get_sgc_munge_result(file_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view munge results")
    row = query.get_sgc_munge_result(engine, file_id)
    if row is None:
        raise fastapi.HTTPException(status_code=404,
                                    detail="No munge result for that file id")
    fields = {k: row.get(k) for k in SGCMungeResult.model_fields if k in row}
    for flag in ("has_eaf", "has_info"):
        if fields.get(flag) is not None:
            fields[flag] = bool(fields[flag])

    def _url(key):
        return _qc_plots_presign(key) if key else None

    return SGCMungeResult(
        **fields,
        standardised_url=_url(row.get("standardised_s3_key")),
        munge_json_url=_url(row.get("munge_json_s3_key")),
        ref_mismatch_url=_url(row.get("ref_mismatch_s3_key")),
    )


# ---------------------------------------------------------------------------
# SGC GWAS Meta-Analysis (MA) Results (Manhattan / QQ / meta / summary / top loci)
# ---------------------------------------------------------------------------

def _ma_run_lookup(run_id: str) -> dict:
    row = query.get_sgc_ma_run(engine, run_id)
    if not row:
        raise fastapi.HTTPException(status_code=404, detail="No meta-analysis run with that id")
    return row


@router.get("/sgc/ma/candidates/{phenotype}/{ancestry}")
async def list_ma_candidates_endpoint(phenotype: str, ancestry: str, sex: str = "All",
                                      user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view meta-analysis candidates")
    from sgc_ma import select as sel
    return sel.list_ma_candidates(engine, phenotype, ancestry, sex)


@router.get("/sgc/ma/results", response_model=list[SGCMAResult])
async def list_sgc_ma_results(user: User = Depends(get_sgc_user)):
    if not check_ma_read_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-ma permission to view meta-analysis results")
    return query.get_sgc_ma_results(engine)


@router.get("/sgc/ma/runs/{run_id}/manhattan")
async def get_ma_manhattan(run_id: str, user: User = Depends(get_sgc_user)):
    if not check_ma_read_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-ma permission to view meta-analysis results")
    row = _ma_run_lookup(run_id)
    return {"url": _qc_plots_presign(row.get("manhattan_s3_key"))}


@router.get("/sgc/ma/runs/{run_id}/qq")
async def get_ma_qq(run_id: str, user: User = Depends(get_sgc_user)):
    if not check_ma_read_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-ma permission to view meta-analysis results")
    row = _ma_run_lookup(run_id)
    return {"url": _qc_plots_presign(row.get("qq_s3_key"))}


@router.get("/sgc/ma/runs/{run_id}/meta")
async def get_ma_meta(run_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to download meta-analysis results")
    row = _ma_run_lookup(run_id)
    return {"url": _qc_plots_presign(row.get("meta_s3_key"))}


@router.get("/sgc/ma/runs/{run_id}/summary")
async def get_ma_summary(run_id: str, user: User = Depends(get_sgc_user)):
    if not check_ma_read_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-ma permission to view meta-analysis results")
    row = _ma_run_lookup(run_id)
    key = row.get("summary_json_s3_key")
    if not key:
        raise fastapi.HTTPException(status_code=404, detail="Summary not yet available")
    s3_client = boto3.client("s3", region_name=s3.S3_REGION)
    try:
        obj = s3_client.get_object(Bucket=QC_PLOTS_BUCKET, Key=key)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            raise fastapi.HTTPException(status_code=404, detail="summary.json not found in S3")
        raise
    return fastapi.responses.Response(content=obj["Body"].read(),
                                      media_type="application/json")


@router.get("/sgc/ma/runs/{run_id}/top-loci")
async def get_ma_top_loci(run_id: str, user: User = Depends(get_sgc_user)):
    if not check_ma_read_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-ma permission to view meta-analysis results")
    row = _ma_run_lookup(run_id)
    key = row.get("top_loci_s3_key")
    if not key:
        raise fastapi.HTTPException(status_code=404, detail="Top loci not yet available")
    s3_client = boto3.client("s3", region_name=s3.S3_REGION)
    try:
        obj = s3_client.get_object(Bucket=QC_PLOTS_BUCKET, Key=key)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("NoSuchKey", "404"):
            raise fastapi.HTTPException(status_code=404, detail="top_loci.tsv not found in S3")
        raise
    raw = obj["Body"].read().decode()
    lines = [ln for ln in raw.splitlines() if ln.strip()]
    if not lines:
        return []
    header = lines[0].split("\t")
    return [dict(zip(header, ln.split("\t"))) for ln in lines[1:]]


@router.get("/sgc/forest")
async def get_sgc_forest(variant: str, run_id: list[str] = Query(...), file_id: Optional[list[str]] = Query(None),
                         cohorts: bool = True, format: str = "json", user: User = Depends(get_sgc_user)):
    """One variant (chrom:pos or chrom:pos:ref:alt) across the given METAL runs and the cohort files
    behind them, for a forest plot. `file_id` limits the cohort rows to those files; `cohorts=false`
    reads no cohort file. `format=tsv` downloads the same rows as a TSV."""
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view forest-plot data")
    if format not in ("json", "tsv"):
        raise fastapi.HTTPException(status_code=422, detail="format must be json or tsv")

    io = sgc_forest.s3_forest_io(engine, QC_PLOTS_BUCKET)       # built here, not in a worker thread

    def run_lookup():
        return sgc_forest.lookup(variant_text=variant, run_ids=run_id, file_ids=file_id, cohorts=cohorts, io=io)
    try:
        result = await run_in_threadpool(run_lookup)
    except sgc_forest.ForestError as e:
        raise fastapi.HTTPException(status_code=e.status_code, detail=e.detail)
    if format == "json":
        return result
    if "markers" in result:
        raise fastapi.HTTPException(status_code=422,
            detail=f"several variants at this position: {', '.join(result['markers'])}; add ref:alt")
    return fastapi.responses.Response(
        content=sgc_forest.to_tsv(result), media_type="text/tab-separated-values",
        headers={"Content-Disposition": f'attachment; filename="{sgc_forest.tsv_filename(result)}"'})


@router.post("/sgc/ma/run")
async def launch_sgc_ma_run(req: MARunRequest, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to launch a meta-analysis")
    if not is_valid_bucket(req.ancestry, req.sex):
        raise fastapi.HTTPException(status_code=400,
            detail=f"Invalid meta-analysis target ({req.ancestry}, {req.sex}) — not one of the nine valid ancestry/sex buckets")
    if len(req.file_ids) < 2:
        raise fastapi.HTTPException(status_code=400,
            detail="A meta-analysis needs at least two GWAS files")
    from sgc_ma import submit_ma_batch
    run_id = query.insert_sgc_ma_run(
        engine, req.phenotype, req.ancestry, sex=req.sex, run_type="manual", label=req.label,
        dataset_file_ids=req.file_ids, maf_min=req.maf_min, info_min=req.info_min,
        submitted_by=user.user_name)
    batch = boto3.client("batch", region_name=s3.S3_REGION)
    submit_ma_batch.submit_run(engine=engine, batch=batch, run_id=run_id,
                               bucket=s3.BASE_BUCKET,
                               db_name=os.environ.get("DATA_REGISTRY_DB_NAME", "dataregistry_qa"))
    return {"run_id": run_id}


MA_ARTIFACT_KEY_COLUMNS = ("manhattan_s3_key", "qq_s3_key", "meta_s3_key",
                           "summary_json_s3_key", "summary_tsv_s3_key", "top_loci_s3_key")
MA_TERMINAL_STATUSES = ("SUCCEEDED", "FAILED")


def _ma_run_s3_keys(row: dict) -> list[str]:
    """Every S3 object belonging to one MA run.

    The worker writes all artifacts under a single `.../{run_id}/` prefix, so listing
    that prefix also catches sidecars no column records (e.g. summary.json.pre-backfill).
    Rows predating the multi-run layout store flat `.../{phenotype}/{ancestry}/` keys
    with no run_id segment; that prefix is shared with other runs, so for those we fall
    back to exactly the keys the row records rather than deleting a sibling's results.
    """
    recorded = [row[c] for c in MA_ARTIFACT_KEY_COLUMNS if row.get(c)]
    run_id = row["id"]
    keys = set(recorded)
    prefixes = {k.rsplit("/", 1)[0] + "/" for k in recorded
                if k.rsplit("/", 1)[0].endswith("/" + run_id)}
    if prefixes:
        s3_client = boto3.client("s3", region_name=s3.S3_REGION)
        paginator = s3_client.get_paginator("list_objects_v2")
        for prefix in prefixes:
            for page in paginator.paginate(Bucket=QC_PLOTS_BUCKET, Prefix=prefix):
                keys.update(o["Key"] for o in page.get("Contents", []))
    return sorted(keys)


@router.delete("/sgc/ma/runs/{run_id}")
async def delete_ma_run(run_id: str, user: User = Depends(get_sgc_user)):
    """Delete one meta-analysis run: its Batch job, its S3 artifacts, then its row."""
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to delete a meta-analysis")
    row = _ma_run_lookup(run_id)

    # Terminate first: a live worker would otherwise keep writing artifacts after we
    # have listed them, stranding objects under a prefix nothing references any more.
    if row.get("status") not in MA_TERMINAL_STATUSES and row.get("batch_job_id"):
        try:
            boto3.client("batch", region_name=s3.S3_REGION).terminate_job(
                jobId=row["batch_job_id"], reason=f"MA run {run_id} deleted by {user.user_name}")
        except ClientError:
            logger.exception("Could not terminate Batch job %s for deleted MA run %s",
                             row["batch_job_id"], run_id)

    keys = _ma_run_s3_keys(row)
    if keys:
        s3_client = boto3.client("s3", region_name=s3.S3_REGION)
        for i in range(0, len(keys), 1000):  # delete_objects caps at 1000 keys per call
            s3_client.delete_objects(Bucket=QC_PLOTS_BUCKET,
                                     Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})

    query.delete_sgc_ma_run(engine, run_id)
    return {"run_id": run_id, "objects_deleted": len(keys)}


@router.get("/sgc/ma/ignore", response_model=list[MAIgnoreEntry])
async def list_sgc_ma_ignore(user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view the MA ignore-list")
    return query.list_ma_ignore(engine)


@router.get("/sgc/cohorts/{cohort_id}/ma-ignore", response_model=list[MAIgnoreEntry])
async def list_sgc_cohort_ma_ignore(cohort_id: str, user: User = Depends(get_sgc_user)):
    """
    MA ignore entries (GWAS excluded from meta-analysis, with reasons) for one cohort.
    - The cohort's uploader can see their own cohort's entries
    - Users with sgc-review-data or sgc-review-ma can see any cohort's entries
    """
    cohort_data = query.get_sgc_cohort_by_id(engine, cohort_id)
    if not cohort_data:
        raise fastapi.HTTPException(status_code=404, detail="Cohort not found")
    cohort_owner = cohort_data[0]['uploaded_by']
    if not (cohort_owner == user.user_name or check_ma_read_permissions(user)):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You can only view meta-analysis exclusions for cohorts you uploaded")
    return query.list_ma_ignore_for_cohort(engine, cohort_id)


@router.post("/sgc/ma/ignore", response_model=MAIgnoreEntry)
async def add_sgc_ma_ignore(req: MAIgnoreCreateRequest, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to modify the MA ignore-list")
    if not query.get_sgc_gwas_file_by_id(engine, req.file_id):
        raise fastapi.HTTPException(status_code=400, detail=f"Unknown file_id '{req.file_id}'")
    try:
        return query.insert_ma_ignore(engine, req.file_id, req.reason, user.user_name)
    except IntegrityError:
        raise fastapi.HTTPException(status_code=400, detail=f"Unknown file_id '{req.file_id}'")


_VALID_ANCESTRY = {"Combined", "AFR", "AMR", "EAS", "EUR", "MID", "SAS"}
_VALID_SEX = {"All", "Male", "Female"}


def is_valid_bucket(ancestry: str, sex: str) -> bool:
    """One of the nine valid MA targets: non-'All' sex requires pooled ('Combined') ancestry."""
    return (ancestry in _VALID_ANCESTRY and sex in _VALID_SEX
            and (sex == "All" or ancestry == "Combined"))


def parse_bulk_ignore_rows(content: str) -> list:
    """Parse a bulk MA-ignore file into [{file_id, reason, excluded_by}] rows. Accepts CSV,
    TSV, or whitespace-delimited quoted values (R write.table style). Header-aware (a header
    naming 'file_id' is detected; else positional file_id,reason,excluded_by). Rows without a
    file_id are skipped."""
    import csv
    import io
    lines = [ln for ln in content.splitlines() if ln.strip()]
    if not lines:
        return []
    first = lines[0]
    delim = "\t" if "\t" in first else ("," if "," in first else " ")
    parsed = list(csv.reader(io.StringIO("\n".join(lines)),
                             delimiter=delim, skipinitialspace=True))
    if delim == " ":  # collapse empties from consecutive spaces
        parsed = [[c for c in row if c != ""] for row in parsed]
    parsed = [row for row in parsed if row]
    if not parsed:
        return []
    cols = ["file_id", "reason", "excluded_by"]
    header = [c.strip().lower() for c in parsed[0]]
    if "file_id" in header:
        idx = {n: (header.index(n) if n in header else None) for n in cols}
        data = parsed[1:]
    else:
        idx = {n: i for i, n in enumerate(cols)}
        data = parsed

    def cell(cells, name):
        i = idx.get(name)
        return cells[i].strip() if (i is not None and i < len(cells)) else ""

    rows = []
    for cells in data:
        fid = cell(cells, "file_id")
        if fid:
            rows.append({"file_id": fid, "reason": cell(cells, "reason"),
                         "excluded_by": cell(cells, "excluded_by")})
    return rows


@router.post("/sgc/ma/ignore/bulk")
async def bulk_add_sgc_ma_ignore(file: UploadFile, user: User = Depends(get_sgc_user)):
    """Bulk-add MA ignore entries from an uploaded file of (file_id, reason, excluded_by)
    rows. Each file_id is validated against sgc_gwas_files and upserted. Partial success:
    valid rows applied, invalid rows returned in `skipped`."""
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to modify the MA ignore-list")
    content = (await file.read()).decode("utf-8-sig", errors="replace")
    rows = parse_bulk_ignore_rows(content)
    if not rows:
        raise fastapi.HTTPException(status_code=400, detail="No file_id rows found in the uploaded file")
    added, skipped = 0, []
    for r in rows:
        if not query.get_sgc_gwas_file_by_id(engine, r["file_id"]):
            skipped.append({"file_id": r["file_id"], "reason": "no GWAS file with that id"}); continue
        try:
            query.insert_ma_ignore(engine, r["file_id"], r["reason"] or "",
                                   r["excluded_by"] or user.user_name)
            added += 1
        except IntegrityError:
            skipped.append({"file_id": r["file_id"], "reason": "file no longer exists"})
    return {"added": added, "skipped_count": len(skipped), "skipped": skipped}


@router.delete("/sgc/ma/ignore")
async def delete_all_sgc_ma_ignore(user: User = Depends(get_sgc_user)):
    """Clear the whole MA ignore-list. Returns the number of entries removed."""
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to modify the MA ignore-list")
    return {"removed": query.delete_all_ma_ignore(engine)}


@router.delete("/sgc/ma/ignore/{ignore_id}")
async def delete_sgc_ma_ignore(ignore_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to modify the MA ignore-list")
    deleted = query.delete_ma_ignore(engine, ignore_id)
    if not deleted:
        raise fastapi.HTTPException(status_code=404,
            detail=f"MA ignore entry '{ignore_id}' not found")
    return {"message": f"MA ignore entry '{ignore_id}' deleted"}


@router.get("/sgc/liftover/{file_id}", response_model=SGCLiftoverJob)
async def get_sgc_liftover(file_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to view liftover output")
    job = query.get_sgc_liftover_job_for_file(engine, file_id)
    if job is None:
        raise fastapi.HTTPException(status_code=404,
            detail="No liftover job found for this file")
    return job


@router.get("/sgc/liftover/{file_id}/unmapped-url")
async def get_sgc_liftover_unmapped_url(file_id: str, user: User = Depends(get_sgc_user)):
    if not check_review_permissions(user):
        raise fastapi.HTTPException(status_code=403,
            detail="You need sgc-review-data permission to download unmapped variants")
    job = query.get_sgc_liftover_job_for_file(engine, file_id)
    if job is None or not job.get("unmapped_s3_path"):
        raise fastapi.HTTPException(status_code=404,
            detail="No unmapped-variants file for this file's liftover")
    # unmapped_s3_path is a full s3://<bucket>/<key>; the bucket is env-specific
    # (dig-data-registry-qa on QA), so parse it rather than assuming s3.BASE_BUCKET.
    uri = job["unmapped_s3_path"]
    without_scheme = uri[len("s3://"):] if uri.startswith("s3://") else uri
    bucket, _, key = without_scheme.partition("/")
    return {"presigned_url": s3.get_signed_url(bucket, key)}


SGC_LIFTOVER_WAVE_CAP = 50


def _kick_off_sgc_liftover(background_tasks: BackgroundTasks, file_row: dict,
                           submitted_by: str) -> str:
    """Insert a PENDING sgc_liftover_jobs row and schedule the background
    submit-and-await for one GWAS file, reusing the operator driver's helpers so
    the button and the CLI submit identical jobs. Returns the liftover job id.
    Raises ValueError if the file's build isn't liftable or its column_mapping
    is missing keys (caller skips + reports that file)."""
    from dataregistry.api import batch
    from sgc_ma.select import normalize_build
    from sgc_liftover.submit_liftover_batch import (
        to_worker_column_mapping, ucsc_source_build, make_liftover_callback,
        _coerce_map, _SGC_ARCHIVE_PREFIX,
    )

    file_id = file_row["file_id"]
    s3_key = file_row["s3_path"]
    file_name = os.path.basename(s3_key)
    src = ucsc_source_build(normalize_build(file_row["genome_build"]))
    worker_map = to_worker_column_mapping(_coerce_map(file_row["column_mapping"]))

    bucket = s3.BASE_BUCKET
    input_s3 = f"s3://{bucket}/{s3_key}"
    archive_s3 = f"s3://{bucket}/{_SGC_ARCHIVE_PREFIX}/{file_id}/{file_name}"
    unmapped_s3 = f"s3://{bucket}/sgc/liftover/{file_id}/unmapped.tsv"
    summary_s3 = f"s3://{bucket}/sgc/liftover/{file_id}/summary.json"

    lid = query.insert_sgc_liftover_pending(
        engine, file_id, src, "hg38", archive_s3, unmapped_s3, submitted_by)
    query.update_sgc_liftover_job(engine, lid, status="RUNNING")

    job_config = {
        "jobName": f"sgc-liftover-{file_id[:16]}",
        "jobQueue": "gwas-liftover-job-queue",
        "jobDefinition": "gwas-liftover-job",
        "parameters": {
            "input-s3-path": input_s3, "output-s3-path": input_s3,  # replace-in-place
            "archive-s3-path": archive_s3, "unmapped-s3-path": unmapped_s3,
            "summary-s3-path": summary_s3, "source-build": src, "target-build": "hg38",
            "column-mapping": json.dumps(worker_map), "job-id": lid,
        },
    }
    background_tasks.add_task(
        batch.submit_and_await_job, engine, job_config,
        make_liftover_callback(file_id), lid, False)
    return lid


@router.post("/sgc/liftover/run-all")
async def run_all_sgc_liftover(background_tasks: BackgroundTasks,
                               user: User = Depends(get_sgc_user)):
    """Submit liftover for the next wave of GWAS files that need it.

    Reviewer-gated. Selects files whose effective build is GRCh37 with no
    SUCCEEDED/in-flight liftover (reusing the operator driver's selection), caps
    the wave at SGC_LIFTOVER_WAVE_CAP, and submits each in the background. The
    big historical backlog is cleared operationally; this button governs the
    steady-state trickle of new GRCh37 uploads. Returns how many were submitted
    and how many liftable files remain for the next click.
    """
    if not check_review_permissions(user):
        raise fastapi.HTTPException(
            status_code=403,
            detail="You need 'sgc-review-data' permission to run liftover")

    from sgc_liftover.submit_liftover_batch import select_liftable, plan_liftover_wave

    try:
        liftable, unrecognized = select_liftable(engine, None)
        wave, remaining = plan_liftover_wave(liftable, SGC_LIFTOVER_WAVE_CAP)

        submitted, skipped = [], []
        for file_row in wave:
            try:
                lid = _kick_off_sgc_liftover(background_tasks, file_row, user.user_name)
                submitted.append({"file_id": file_row["file_id"], "liftover_job_id": lid})
            except Exception as e:
                # Per-file resilience for a bulk submit: a bad build/column_mapping
                # (ValueError) or a transient DB error on one file records that file
                # in `skipped` and lets the wave continue, so files already submitted
                # in this call are still reported instead of being lost to a 500.
                skipped.append({"file_id": file_row["file_id"], "reason": str(e)})

        return {
            "message": f"Submitted {len(submitted)} liftover job(s)",
            "submitted": len(submitted),
            "remaining": remaining + len(skipped),
            "skipped": skipped,
            "unrecognized_count": len(unrecognized),
        }
    except fastapi.HTTPException:
        raise
    except Exception as e:
        raise fastapi.HTTPException(status_code=500, detail=f"Error running liftover: {str(e)}")
