import setuptools
import os

# Safe read for README.md to prevent installation-time crashes
long_description = "databricks_helper package"
if os.path.exists('README.md'):
    with open('README.md', 'r', encoding='utf-8') as fh:
        long_description = fh.read()

setuptools.setup(
    name='databricks_helper',               # name of the package
    version='0.0.4',                        # release version; bump on every change so pip installs the update
    author='ahamptonTIA',                   # org/author
    description=\
        '''
        databricks_helper

        The databricks_helper package is a collection of helper functions
        used within databricks.   
         
        ''',
    long_description=long_description,      # long description read from the the readme file
    long_description_content_type='text/markdown',
    classifiers=[                           # information to filter the project on PyPi website
                        'Programming Language :: Python :: 3',
                        'License :: OSI Approved :: MIT License',
                        'Operating System :: OS Independent',
                        'Natural Language :: English',
                        'Programming Language :: Python :: 3.10',
                        'Programming Language :: Python :: 3.11',
                        'Programming Language :: Python :: 3.12',
                        ],                                      
    python_requires='>=3.10,<4.0',          # Databricks Runtime 15.1+ supports Python 3.10+
    #py_modules=['databricks_helper'],      # name of the python package     
    package_dir={'':'src'},                 # directory of the source code of the package
    packages=setuptools.find_packages(where="src"), # list of all python modules to be installed
    install_requires=[           # package dependencies
                        # pandas and pyspark are provided by Databricks runtimes and are not
                        # listed, so installing this package never replaces the runtime versions
                        # 'pandas>=1.4.4',
                        'openpyxl>=3.0.0,<4.0.0',    # Excel read/write (df.py); not preinstalled on serverless
                    ]
    )
