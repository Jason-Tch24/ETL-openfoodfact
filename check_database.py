#!/usr/bin/env python3
"""
Script de vérification de l'état de la base de données MySQL.
Affiche les tables, leur nombre de lignes et les dernières mises à jour.
"""

import mysql.connector
from datetime import datetime

# Configuration de connexion
DB_CONFIG = {
    'host': '127.0.0.1',
    'port': 3307,
    'database': 'off_dm',
    'user': 'off_user',
    'password': 'off_pass'
}

def print_header(text):
    """Affiche un en-tête formaté"""
    print(f"\n{'='*70}")
    print(f"  {text}")
    print(f"{'='*70}\n")

def check_database_status():
    """Vérifie et affiche l'état de la base de données"""
    
    try:
        # Connexion à MySQL
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor()
        
        print_header("📊 ÉTAT DE LA BASE DE DONNÉES OpenFoodFacts")
        
        print(f"🕐 Date/Heure: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"🗄️  Base de données: {DB_CONFIG['database']}")
        print(f"🔌 Hôte: {DB_CONFIG['host']}:{DB_CONFIG['port']}")
        print(f"✅ Connexion: RÉUSSIE\n")
        
        # Liste des tables avec leur nombre de lignes
        print_header("📋 TABLES ET NOMBRE D'ENREGISTREMENTS")
        
        cursor.execute("SHOW TABLES")
        tables = [table[0] for table in cursor.fetchall()]
        
        total_records = 0
        for table in sorted(tables):
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            total_records += count
            
            # Icône en fonction du type de table
            icon = "📊" if table.startswith("fact_") else "📁"
            print(f"  {icon} {table:<30} {count:>10,} enregistrements")
        
        print(f"\n  {'Total':<30} {total_records:>10,} enregistrements")
        
        # Vérification des index
        print_header("🔍 INDEX ET CONTRAINTES")
        
        cursor.execute("""
            SELECT COUNT(DISTINCT INDEX_NAME) as index_count
            FROM information_schema.STATISTICS
            WHERE TABLE_SCHEMA = 'off_dm'
        """)
        index_count = cursor.fetchone()[0]
        print(f"  📑 Index créés: {index_count}")
        
        cursor.execute("""
            SELECT COUNT(*) as fk_count
            FROM information_schema.TABLE_CONSTRAINTS
            WHERE TABLE_SCHEMA = 'off_dm' AND CONSTRAINT_TYPE = 'FOREIGN KEY'
        """)
        fk_count = cursor.fetchone()[0]
        print(f"  🔗 Clés étrangères: {fk_count}")
        
        cursor.execute("""
            SELECT COUNT(*) as unique_count
            FROM information_schema.TABLE_CONSTRAINTS
            WHERE TABLE_SCHEMA = 'off_dm' AND CONSTRAINT_TYPE = 'UNIQUE'
        """)
        unique_count = cursor.fetchone()[0]
        print(f"  🔒 Contraintes UNIQUE: {unique_count}")
        
        # Si des données existent, afficher quelques statistiques
        if total_records > 0:
            print_header("📈 STATISTIQUES DES DONNÉES")
            
            # Stats sur les produits
            cursor.execute("SELECT COUNT(*) FROM dim_product WHERE is_current = 1")
            current_products = cursor.fetchone()[0]
            print(f"  🛍️  Produits actifs: {current_products:,}")
            
            # Stats sur les marques
            cursor.execute("SELECT COUNT(*) FROM dim_brand")
            brands = cursor.fetchone()[0]
            print(f"  🏷️  Marques: {brands:,}")
            
            # Stats sur les catégories
            cursor.execute("SELECT COUNT(*) FROM dim_category")
            categories = cursor.fetchone()[0]
            print(f"  📦 Catégories: {categories:,}")
            
            # Stats nutritionnelles
            cursor.execute("""
                SELECT 
                    AVG(energy_kcal_100g) as avg_kcal,
                    AVG(proteins_100g) as avg_proteins,
                    AVG(completeness_score) as avg_completeness
                FROM fact_nutrition_snapshot
                WHERE energy_kcal_100g IS NOT NULL
            """)
            stats = cursor.fetchone()
            if stats[0]:
                print(f"  ⚡ Énergie moyenne: {stats[0]:.1f} kcal/100g")
                print(f"  💪 Protéines moyennes: {stats[1]:.1f} g/100g")
                print(f"  ✨ Score de complétude moyen: {stats[2]:.2%}")
            
            # Distribution Nutri-Score
            cursor.execute("""
                SELECT nutriscore_grade, COUNT(*) as count
                FROM fact_nutrition_snapshot
                WHERE nutriscore_grade IS NOT NULL
                GROUP BY nutriscore_grade
                ORDER BY nutriscore_grade
            """)
            nutriscore_dist = cursor.fetchall()
            if nutriscore_dist:
                print(f"\n  🎯 Distribution Nutri-Score:")
                for grade, count in nutriscore_dist:
                    print(f"     Grade {grade}: {count:,} produits")
        
        print_header("✅ BASE DE DONNÉES OPÉRATIONNELLE")
        
        cursor.close()
        conn.close()
        
        return True
        
    except mysql.connector.Error as err:
        print_header("❌ ERREUR DE CONNEXION")
        print(f"  Erreur: {err}")
        print(f"\n  Vérifiez que Docker MySQL est démarré:")
        print(f"  → docker ps | grep mysql")
        print(f"  → docker compose up -d")
        return False
    
    except Exception as e:
        print_header("❌ ERREUR")
        print(f"  Erreur inattendue: {e}")
        return False

if __name__ == "__main__":
    check_database_status()
