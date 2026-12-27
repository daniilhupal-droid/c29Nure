#!/bin/sh
# Generates the shared request/response models of both parts from the OpenAPI contracts.
# Run from the project root after changing web/openapi.yaml or dpc/openapi.yaml:
#   sh tools/gen-contracts.sh          (needs: pip install datamodel-code-generator)
set -eu
for part in web dpc; do
  datamodel-codegen \
    --input "$part/openapi.yaml" --input-file-type openapi \
    --output "shared/c29_shared/${part}_models.py" \
    --output-model-type pydantic_v2.BaseModel \
    --target-python-version 3.13 \
    --use-standard-collections --use-union-operator --field-constraints --strict-nullable --strict-types bool \
    --use-schema-description --use-field-description \
    --disable-timestamp --custom-file-header "# Generated from $part/openapi.yaml by tools/gen-contracts.sh. Do not edit."
done
echo "models: shared/c29_shared/web_models.py shared/c29_shared/dpc_models.py"
