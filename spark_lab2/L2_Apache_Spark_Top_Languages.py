from pathlib import Path
import re
from pyspark.sql import SparkSession, functions as F, Window, types as T

BASE_DIR = Path.cwd()

def detect_inputs(base_dir: Path):
    posts_candidates = [
        base_dir / 'posts_sample.xml',
        base_dir / 'demo_posts_2010_2020.xml',
        base_dir / 'Posts_small.xml',
    ]
    langs_candidates = [base_dir / 'programming-languages.csv']
    posts_path = next((p for p in posts_candidates if p.exists() and p.stat().st_size > 0), None)
    langs_path = next((p for p in langs_candidates if p.exists() and p.stat().st_size > 0), None)
    return posts_path, langs_path

def normalize_language_name(name: str) -> str:
    s = str(name).strip().lower()
    s = s.replace('–', '-')
    s = re.sub(r'\s*-\s*iso/iec.*$', '', s)
    s = re.sub(r'\s*-\s*ecma.*$', '', s)
    s = re.sub(r'\s*\(.*?\)', '', s).strip()
    return s

def make_aliases(name: str):
    canonical = normalize_language_name(name)
    aliases = {canonical}
    aliases.add(canonical.replace(' ', ''))
    aliases.add(canonical.replace(' ', '-'))
    aliases.add(canonical.replace('-', ' '))
    aliases.add(canonical.replace('-', ''))
    aliases.add(canonical.replace(' ', '').replace('-', ''))

    if canonical == 'c#':
        aliases.update({'csharp'})
    if canonical == 'f#':
        aliases.update({'fsharp'})
    if canonical == 'c++':
        aliases.update({'cpp'})
    if canonical == 'objective-c':
        aliases.update({'objectivec'})
    if canonical == 'golang':
        aliases.update({'go'})
    if canonical == 'visual basic .net':
        aliases.update({'vb.net', 'vbnet', 'visual-basic-.net'})
    if canonical == '.net':
        aliases.update({'dotnet'})

    aliases = {a.strip().lower() for a in aliases if a and a.strip()}
    return sorted(aliases)

def main():
    spark = (
        SparkSession.builder
        .appName('L2 Top Languages Report')
        .master('local[*]')
        .getOrCreate()
    )

    posts_path, langs_path = detect_inputs(BASE_DIR)
    if posts_path is None:
        raise FileNotFoundError('Не найден posts_sample.xml / demo_posts_2010_2020.xml / Posts_small.xml')
    if langs_path is None:
        raise FileNotFoundError('Не найден programming-languages.csv')

    print('posts_path =', posts_path)
    print('langs_path =', langs_path)

    langs_df = (
        spark.read
        .option('header', True)
        .csv(str(langs_path))
        .select('name')
        .na.drop()
    )

    alias_schema = T.StructType([
        T.StructField('original_name', T.StringType(), False),
        T.StructField('canonical_name', T.StringType(), False),
        T.StructField('alias', T.StringType(), False),
    ])

    alias_rdd = langs_df.rdd.flatMap(
        lambda row: [
            (row['name'], normalize_language_name(row['name']), alias)
            for alias in make_aliases(row['name'])
        ]
    )

    language_aliases = (
        spark.createDataFrame(alias_rdd, alias_schema)
        .dropDuplicates(['canonical_name', 'alias'])
    )

    raw = spark.read.text(str(posts_path))
    posts = (
        raw.select(F.col('value').alias('xml_line'))
        .filter(F.col('xml_line').contains('<row '))
        .withColumn('creation_date', F.regexp_extract('xml_line', r'CreationDate="([^"]+)"', 1))
        .withColumn('tags_raw', F.regexp_extract('xml_line', r'Tags="([^"]+)"', 1))
        .withColumn('year', F.substring('creation_date', 1, 4).cast('int'))
        .filter(F.col('tags_raw') != '')
        .filter((F.col('year') >= 2010) & (F.col('year') <= 2020))
        .withColumn('tags_clean', F.regexp_replace('tags_raw', '&gt;&lt;', '|'))
        .withColumn('tags_clean', F.regexp_replace('tags_clean', '&lt;|&gt;', ''))
        .withColumn('tag', F.explode(F.split('tags_clean', r'\|')))
        .withColumn('tag', F.lower(F.trim(F.col('tag'))))
        .filter(F.col('tag') != '')
    )

    matches = (
        posts.join(language_aliases, posts['tag'] == language_aliases['alias'], 'inner')
        .groupBy('year', 'canonical_name')
        .agg(F.count('*').alias('mentions'))
    )

    window_spec = Window.partitionBy('year').orderBy(F.desc('mentions'), F.asc('canonical_name'))

    top10 = (
        matches.withColumn('rank', F.row_number().over(window_spec))
        .filter(F.col('rank') <= 10)
        .select('year', 'rank', F.col('canonical_name').alias('language'), 'mentions')
        .orderBy('year', 'rank')
    )

    top10.show(200, truncate=False)

    output_dir = BASE_DIR / 'top_languages_report_parquet'
    top10.write.mode('overwrite').parquet(str(output_dir))
    print('Parquet сохранён в:', output_dir)

    spark.stop()

if __name__ == '__main__':
    main()
